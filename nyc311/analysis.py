"""Phase 3 analysis pipeline: marts, quality, and publication JSON."""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path

from .backfill import HISTORY_START
from .checkpoint import Checkpoint, RunHistory
from .coverage import check_coverage
from .errors import IngestError, ValidationError
from .exports import (
    atomic_write_json,
    build_dashboard,
    build_status,
)
from .incremental import require_update_ready
from .marts import MartPack, build_mart_pack
from .metrics import DEFAULT_TOP_N, MIN_SAMPLE
from .paths import DataPaths
from .periods import nyc_today
from .quality import QualityReport, run_quality_checks
from .store import StoreValidation, validate_store

logger = logging.getLogger(__name__)

_STATUS_READ_FAILURE = (
    "the previous status could not be read; rerun analyze to clear it"
)


@dataclass(frozen=True)
class AnalysisResult:
    """Outcome of one full Phase 3 analysis build."""

    marts: MartPack
    quality: QualityReport
    dashboard_path: Path
    status_path: Path
    insights_path: Path
    generated_at: datetime
    run_id: str | None


def _dashboard_state(out_dir: Path) -> tuple[bool, str | None]:
    """Return whether dashboard.json exists and its usable run id, if any."""

    path = out_dir / "dashboard.json"
    if not path.is_file():
        return False, None
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return True, None
    if not isinstance(payload, dict):
        return True, None
    meta = payload.get("meta")
    if not isinstance(meta, dict):
        return True, None
    value = meta.get("run_id")
    return True, value if isinstance(value, str) and value else None


def _existing_failure(out_dir: Path) -> str | None:
    """Return the error of an existing failed status, if there is one.

    A plain ``export-status`` must not clear a failure that ``analyze`` just
    published. The failed status is cleared only by a successful analysis,
    which writes a new ``ok``/``warn`` status, or by an explicit ``failure``
    message.
    """

    path = out_dir / "status.json"
    if not path.is_file():
        return None
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return _STATUS_READ_FAILURE
    if not isinstance(payload, dict):
        return _STATUS_READ_FAILURE
    state = payload.get("state")
    if not isinstance(state, str) or state not in {"ok", "warn", "failed"}:
        return _STATUS_READ_FAILURE
    if state != "failed":
        return None
    error = payload.get("error")
    if isinstance(error, str) and error:
        return error
    return "the previous publication failed; rerun analyze to clear it"


def _write_failure_status(
    *,
    paths: DataPaths,
    out_dir: Path,
    generated_at: datetime,
    checkpoint: Checkpoint | None,
    history: RunHistory,
    store: StoreValidation | None,
    quality: QualityReport | None,
    pack: MartPack | None,
    error: Exception,
) -> None:
    """Best-effort honest status after an analysis failure.

    The previous dashboard may remain in place, but ``status.json`` must stop
    claiming the last success is current. A write failure is logged and the
    original analysis exception is re-raised by the caller.
    """

    try:
        _, dashboard_run_id = _dashboard_state(out_dir)
        status = build_status(
            paths=paths,
            checkpoint=checkpoint,
            history=history,
            store=store,
            quality=quality,
            pack=pack,
            generated_at=generated_at,
            dashboard_run_id=dashboard_run_id,
            failure=f"{type(error).__name__}: {error}",
        )
        atomic_write_json(out_dir / "status.json", status)
    except Exception:  # noqa: BLE001 - preserve the original failure
        logger.exception("could not write failure status")


def run_analysis(
    paths: DataPaths,
    *,
    out_dir: Path,
    as_of: date | None = None,
    generated_at: datetime | None = None,
    min_n: int = MIN_SAMPLE,
    top_n: int = DEFAULT_TOP_N,
) -> AnalysisResult:
    """Build the complete Phase 3 store and publish its JSON exports.

    The accepted 24-month backfill, open snapshot, and every planned partition
    are required. Critical quality failures stop publication; warnings are
    published in ``status`` and on the dashboard. A failure writes a
    ``status.json`` with ``state: "failed"`` before re-raising.
    """

    timestamp = generated_at or datetime.now(timezone.utc)
    if timestamp.tzinfo is None:
        raise ValueError("generated_at must be timezone-aware")
    if min_n < 1:
        raise ValueError("min_n must be positive")
    if top_n < 1:
        raise ValueError("top_n must be positive")
    as_of_date = as_of or nyc_today()
    if not isinstance(as_of_date, date) or isinstance(as_of_date, datetime):
        raise ValueError("as_of must be a date")

    out_dir = Path(out_dir)
    checkpoint: Checkpoint | None = None
    history = RunHistory()
    store: StoreValidation | None = None
    quality: QualityReport | None = None
    pack: MartPack | None = None

    try:
        checkpoint = Checkpoint.load(paths.state_dir / "checkpoint.json")
        if checkpoint is None:
            raise IngestError(
                "analysis requires a complete backfill; no checkpoint found "
                f"under {paths.state_dir}"
            )
        require_update_ready(checkpoint, paths)

        coverage = check_coverage(
            paths,
            checkpoint.detail_start,
            checkpoint.completed_months,
        )
        if not coverage.ok:
            raise ValidationError(
                "analysis requires the accepted 24-month store: "
                + "; ".join(coverage.problems)
            )

        store = validate_store(
            paths, checkpoint.detail_start, HISTORY_START
        )
        if not store.ok:
            raise ValidationError(
                "analysis requires a valid store: "
                + "; ".join(store.problems)
            )

        history = RunHistory.load(paths.state_dir / "runs.json")
        last_success = next(
            (
                record
                for record in reversed(history.records)
                if record.status == "succeeded"
            ),
            None,
        )
        run_id = (
            last_success.run_id
            if last_success is not None
            else checkpoint.last_successful_run_id
        )
        source_updated_at = (
            last_success.source_updated_at
            if last_success is not None
            else None
        )

        quality = run_quality_checks(
            paths,
            detail_start=checkpoint.detail_start,
            history_start=HISTORY_START,
            as_of=as_of_date,
            generated_at=timestamp,
            store_validation=store,
            expected_months=coverage.planned_months,
        )
        if quality.status == "fail":
            raise ValidationError(
                "analysis stopped by critical data-quality checks: "
                + "; ".join(check.check for check in quality.failures)
            )

        pack = build_mart_pack(
            paths,
            as_of=as_of_date,
            built_at=timestamp,
            min_n=min_n,
            quality_report=quality,
        )
        dashboard = build_dashboard(
            pack=pack,
            checkpoint=checkpoint,
            quality=quality,
            generated_at=timestamp,
            as_of=as_of_date,
            run_id=run_id,
            source_updated_at=source_updated_at,
            top_n=top_n,
            min_n=min_n,
        )
        status = build_status(
            paths=paths,
            checkpoint=checkpoint,
            history=history,
            store=store,
            quality=quality,
            pack=pack,
            generated_at=timestamp,
            dashboard_run_id=run_id,
        )

        dashboard_path = atomic_write_json(
            out_dir / "dashboard.json", dashboard
        )
        insights_path = atomic_write_json(
            out_dir / "insights.json", dashboard["insights"]
        )
        status_path = atomic_write_json(out_dir / "status.json", status)

        return AnalysisResult(
            marts=pack,
            quality=quality,
            dashboard_path=dashboard_path,
            status_path=status_path,
            insights_path=insights_path,
            generated_at=timestamp,
            run_id=run_id,
        )
    except Exception as error:
        _write_failure_status(
            paths=paths,
            out_dir=out_dir,
            generated_at=timestamp,
            checkpoint=checkpoint,
            history=history,
            store=store,
            quality=quality,
            pack=pack,
            error=error,
        )
        raise


def export_status(
    paths: DataPaths,
    *,
    out_dir: Path,
    as_of: date | None = None,
    generated_at: datetime | None = None,
    failure: str | None = None,
) -> Path:
    """Write a status-only payload without building marts.

    This is safe on a failed, incomplete, or corrupt checkpoint/run-history
    directory and is intended for the ``if: always()`` publication step.
    An existing failed status is preserved, so a plain rerun cannot clear it;
    only a successful analysis (which writes a new ``ok``/``warn`` status) can.
    ``failure`` forces ``state: failed`` with the supplied message; the refresh
    workflow uses it when an update or analysis step already failed, so a
    healthy store cannot downgrade that failure back to ``ok`` or ``warn``.
    """

    timestamp = generated_at or datetime.now(timezone.utc)
    if timestamp.tzinfo is None:
        raise ValueError("generated_at must be timezone-aware")
    as_of_date = as_of or nyc_today()
    if not isinstance(as_of_date, date) or isinstance(as_of_date, datetime):
        raise ValueError("as_of must be a date")

    out_dir = Path(out_dir)
    reported_failure = failure or _existing_failure(out_dir)
    checkpoint: Checkpoint | None = None
    history = RunHistory()
    store: StoreValidation | None = None
    quality: QualityReport | None = None

    try:
        checkpoint = Checkpoint.load(paths.state_dir / "checkpoint.json")
    except Exception as exc:  # noqa: BLE001 - status reports, it does not fail
        if reported_failure is None:
            reported_failure = f"{type(exc).__name__}: {exc}"
    try:
        history = RunHistory.load(paths.state_dir / "runs.json")
    except Exception as exc:  # noqa: BLE001
        if reported_failure is None:
            reported_failure = f"{type(exc).__name__}: {exc}"

    if checkpoint is not None:
        try:
            store = validate_store(
                paths, checkpoint.detail_start, HISTORY_START
            )
        except Exception as exc:  # noqa: BLE001
            if reported_failure is None:
                reported_failure = f"{type(exc).__name__}: {exc}"
            store = None
        if store is not None:
            try:
                quality = run_quality_checks(
                    paths,
                    detail_start=checkpoint.detail_start,
                    history_start=HISTORY_START,
                    as_of=as_of_date,
                    generated_at=timestamp,
                    store_validation=store,
                    expected_months=checkpoint.completed_months,
                )
            except Exception as exc:  # noqa: BLE001
                if reported_failure is None:
                    reported_failure = f"{type(exc).__name__}: {exc}"
                quality = None

    dashboard_exists, dashboard_run_id = _dashboard_state(out_dir)
    if (
        reported_failure is None
        and dashboard_exists
        and dashboard_run_id is None
    ):
        reported_failure = (
            "StaleDashboardError: dashboard.json has no meta.run_id; "
            "rerun analyze"
        )
    status = build_status(
        paths=paths,
        checkpoint=checkpoint,
        history=history,
        store=store,
        quality=quality,
        pack=None,
        generated_at=timestamp,
        dashboard_run_id=dashboard_run_id,
        dashboard_exists=dashboard_exists,
        failure=reported_failure,
    )
    return atomic_write_json(out_dir / "status.json", status)
