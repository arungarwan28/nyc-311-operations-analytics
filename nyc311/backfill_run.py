"""Backfill execution: monthly fetch/commit, resume loop, and run history.

The planner in ``backfill.py`` stays free of pandas, DuckDB, and the store so
``backfill --dry-run`` remains cheap. This module owns the executor and the
checkpoint transitions.
"""

from __future__ import annotations

import json
import logging
import shutil
from copy import deepcopy
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Sequence

import pandas as pd

from .backfill import MonthPlan, validate_full_backfill_shape
from .checkpoint import (
    RUN_ID_PATTERN,
    Checkpoint,
    RunHistory,
    RunRecord,
    new_run_id,
)
from .config import (
    DEFAULT_CATCHUP_MEMORY_LIMIT_MB,
    DEFAULT_OVERLAP_MINUTES,
    MAX_SOCRATA_PAGE_SIZE,
)
from .errors import CheckpointError, IngestError, ValidationError
from .incremental import (
    CATCHUP_PAGE_SIZE,
    CatchupInterrupted,
    CatchupResult,
    CatchupRunError,
    check_history_start,
    run_catchup,
)
from .ingest import reconcile_ids, row_ids
from .paths import DataPaths
from .periods import NYC_TZ, add_months, month_bounds, month_key, month_start
from .socrata import SocrataClient
from .store import (
    atomic_write_parquet,
    read_partition,
    read_snapshot,
    replace_snapshot,
    upsert_partition,
)
from .validate import clean_page, dedupe_latest

logger = logging.getLogger(__name__)

MONTH_FETCH_ATTEMPTS = 2


@dataclass(frozen=True)
class MonthBatch:
    """Cleaned rows and source-count evidence for one month."""

    frame: pd.DataFrame
    expected_rows: int
    fetched_rows: int
    unique_ids: int
    duplicates_removed: int
    warnings: tuple[str, ...]
    attempts: int


@dataclass(frozen=True)
class MonthResult:
    """Outcome of committing one month to the store."""

    month: str
    partition_path: Path
    expected_rows: int
    fetched_rows: int
    unique_ids: int
    rows_written: int
    attempts: int
    warnings: tuple[str, ...] = ()


@dataclass(frozen=True)
class SnapshotPlan:
    """Pre-window months and boundaries for the open snapshot."""

    months: tuple[date, ...]
    history_start: date
    detail_start: date


@dataclass(frozen=True)
class SnapshotResult:
    """Outcome of replacing the pre-window open snapshot."""

    snapshot_path: Path
    months_run: int
    expected_rows: int
    fetched_rows: int
    unique_ids: int
    rows_written: int
    warnings: tuple[str, ...]
    committed: bool = True


class SnapshotRunError(IngestError):
    """A snapshot month failed after earlier months were fetched."""

    def __init__(self, cause: Exception, result: SnapshotResult) -> None:
        super().__init__(str(cause))
        self.cause = cause
        self.result = result
        self.__cause__ = cause


class SnapshotInterrupted(KeyboardInterrupt):
    """An interrupt carrying the snapshot months completed before it."""

    def __init__(self, result: SnapshotResult) -> None:
        super().__init__("snapshot interrupted")
        self.result = result


def validate_snapshot_plan(
    snapshot: SnapshotPlan, checkpoint: Checkpoint
) -> date:
    """Return the history start after validating exact snapshot coverage."""

    if snapshot.detail_start != month_start(snapshot.detail_start):
        raise ValueError("detail_start must be the first day of a month")
    if snapshot.detail_start != checkpoint.detail_start:
        raise ValueError(
            "snapshot detail_start must match the checkpoint"
        )
    history_start = month_start(snapshot.history_start)
    if history_start >= snapshot.detail_start:
        raise ValueError("history_start must be before detail_start")
    expected_months = tuple(
        add_months(history_start, offset)
        for offset in range(
            (snapshot.detail_start.year - history_start.year) * 12
            + snapshot.detail_start.month
            - history_start.month
        )
    )
    if tuple(snapshot.months) != expected_months:
        raise ValueError(
            "snapshot months must exactly cover history_start through "
            "the month before detail_start"
        )
    return history_start


@dataclass(frozen=True)
class BackfillResult:
    """Outcome of one multi-month detail run."""

    run_id: str
    completed: tuple[MonthResult, ...]
    skipped: tuple[str, ...]
    warnings: tuple[str, ...]
    snapshot: SnapshotResult | None = None
    catchup: CatchupResult | None = None


class BackfillRunError(IngestError):
    """A month failed after earlier months may have committed."""

    def __init__(self, cause: Exception, result: BackfillResult) -> None:
        super().__init__(str(cause))
        self.cause = cause
        self.result = result
        self.__cause__ = cause


class BackfillInterrupted(KeyboardInterrupt):
    """An interrupt carrying the months completed before it."""

    def __init__(self, result: BackfillResult) -> None:
        super().__init__("backfill interrupted")
        self.result = result


def _require_run_id(run_id: str) -> str:
    if not isinstance(run_id, str) or not RUN_ID_PATTERN.fullmatch(run_id):
        raise ValueError(
            "run_id must look like YYYYMMDDTHHMMSSZ-xxxxxxxx"
        )
    return run_id


def initialize_checkpoint(
    paths: DataPaths,
    *,
    dataset_id: str,
    schema_hash: str,
    detail_start: date,
    run_started_at: datetime,
) -> Checkpoint:
    """Load a compatible checkpoint or create one, recording the run start."""

    if run_started_at.tzinfo is None:
        raise ValueError("run_started_at must be timezone-aware")

    path = paths.state_dir / "checkpoint.json"
    checkpoint = Checkpoint.load(path)
    if checkpoint is None:
        checkpoint = Checkpoint.new(
            dataset_id=dataset_id,
            schema_hash=schema_hash,
            detail_start=detail_start,
            created_at=run_started_at,
            backfill_started_at=run_started_at,
        )
    else:
        checkpoint.require_compatible(
            dataset_id=dataset_id,
            schema_hash=schema_hash,
            detail_start=detail_start,
        )
        if checkpoint.backfill_started_at is None:
            checkpoint.backfill_started_at = run_started_at
    # Never rewind the checkpoint clock when an earlier run resumes.
    checkpoint.save(
        path, updated_at=max(run_started_at, checkpoint.updated_at)
    )
    return checkpoint


def fetch_month(
    client: SocrataClient,
    month: MonthPlan,
    *,
    select_fields: Sequence[str],
    page_size: int = MAX_SOCRATA_PAGE_SIZE,
    ingested_at: datetime | None = None,
    open_only: bool = False,
    daily_counts: bool = True,
) -> MonthBatch:
    """Count, fetch, clean, and reconcile one month without writing anything."""

    if ":id" not in select_fields:
        raise ValueError(
            "select_fields must include ':id' for keyset pagination"
        )
    if not 1 <= page_size <= MAX_SOCRATA_PAGE_SIZE:
        raise ValueError(
            f"page_size must be between 1 and {MAX_SOCRATA_PAGE_SIZE}"
        )

    fetched_at = ingested_at or datetime.now(timezone.utc)
    last_errors: list[str] = []

    for attempt in range(1, MONTH_FETCH_ATTEMPTS + 1):
        if daily_counts:
            expected_rows = _count_created_days(
                client, month, open_only=open_only
            )
        else:
            expected_rows = client.count_created_window(
                month.count_start,
                month.count_end,
                open_only=open_only,
            )
        frames: list[pd.DataFrame] = []
        ids: list[str] = []
        warnings: list[str] = []
        duplicates_removed = 0

        for page in client.iter_created_window(
            month.count_start,
            month.count_end,
            select_fields,
            page_size=page_size,
            open_only=open_only,
        ):
            frame, result = clean_page(
                page, select_fields, ingested_at=fetched_at
            )
            if not result.ok:
                raise ValidationError(
                    f"{month_key(month.month)}: " + "; ".join(result.errors)
                )
            warnings.extend(result.warnings)
            duplicates_removed += result.duplicates_removed
            frames.append(frame)
            ids.extend(row_ids(page))

        if frames:
            combined = pd.concat(frames, ignore_index=True)
            combined, global_duplicates = dedupe_latest(combined)
            duplicates_removed += global_duplicates
        else:
            combined = pd.DataFrame()

        report = reconcile_ids(ids, expected_rows)
        if report["ok"]:
            return MonthBatch(
                frame=combined,
                expected_rows=expected_rows,
                fetched_rows=int(report["fetched_rows"]),
                unique_ids=int(report["unique_ids"]),
                duplicates_removed=duplicates_removed,
                warnings=tuple(dict.fromkeys(warnings)),
                attempts=attempt,
            )

        last_errors = list(report["errors"])
        logger.warning(
            "%s reconciliation mismatch on attempt %s/%s: %s",
            month_key(month.month),
            attempt,
            MONTH_FETCH_ATTEMPTS,
            "; ".join(last_errors),
        )

    raise IngestError(
        f"{month_key(month.month)} reconciliation failed after "
        f"{MONTH_FETCH_ATTEMPTS} attempts: " + "; ".join(last_errors)
    )


def backfill_month(
    client: SocrataClient,
    checkpoint: Checkpoint,
    paths: DataPaths,
    month: MonthPlan,
    *,
    run_id: str,
    select_fields: Sequence[str],
    page_size: int = MAX_SOCRATA_PAGE_SIZE,
    now: datetime | None = None,
    ingested_at: datetime | None = None,
) -> MonthResult:
    """Fetch one month, stage it, upsert its partition, and mark it complete."""

    _require_run_id(run_id)
    key = month_key(month.month)
    if key in checkpoint.completed_months:
        raise ValueError(f"{key} is already marked complete")

    timestamp = now or datetime.now(timezone.utc)
    if timestamp.tzinfo is None:
        raise ValueError("now must be a timezone-aware datetime")
    # A resumed run must not rewind the checkpoint clock.
    timestamp = max(timestamp, checkpoint.updated_at)
    if key < month_key(checkpoint.detail_start):
        raise ValueError(f"{key} is before the checkpoint detail start")
    operation_month = month_key(timestamp.astimezone(NYC_TZ).date())
    if key > operation_month:
        raise ValueError(f"{key} is after the operation month")

    batch = fetch_month(
        client,
        month,
        select_fields=select_fields,
        page_size=page_size,
        ingested_at=ingested_at or timestamp,
    )

    run_dir = paths.raw_backfill / run_id / key
    if run_dir.exists():
        shutil.rmtree(run_dir)
    run_dir.mkdir(parents=True, exist_ok=True)
    if not batch.frame.empty:
        atomic_write_parquet(batch.frame, run_dir / "rows.parquet")
    _write_summary(
        run_dir / "summary.json",
        {
            "run_id": run_id,
            "month": key,
            "count_start": month.count_start.isoformat(),
            "count_end": month.count_end.isoformat(),
            "expected_rows": batch.expected_rows,
            "fetched_rows": batch.fetched_rows,
            "unique_ids": batch.unique_ids,
            "duplicates_removed": batch.duplicates_removed,
            "rows_written": len(batch.frame),
            "attempts": batch.attempts,
            "warnings": list(batch.warnings),
            "written_at": timestamp.isoformat(),
        },
    )

    if not batch.frame.empty:
        upsert_partition(paths, month.month, batch.frame)
    updated_checkpoint = deepcopy(checkpoint)
    updated_checkpoint.mark_month_complete(
        month.month, updated_at=timestamp
    )
    updated_checkpoint.save(
        paths.state_dir / "checkpoint.json", updated_at=timestamp
    )
    checkpoint.backfill_status = updated_checkpoint.backfill_status
    checkpoint.completed_months = list(updated_checkpoint.completed_months)
    checkpoint.updated_at = updated_checkpoint.updated_at
    _clear_month_staging(paths, key)

    return MonthResult(
        month=key,
        partition_path=month.partition_path,
        expected_rows=batch.expected_rows,
        fetched_rows=batch.fetched_rows,
        unique_ids=batch.unique_ids,
        rows_written=len(batch.frame),
        attempts=batch.attempts,
        warnings=batch.warnings,
    )


def run_backfill(
    client: SocrataClient,
    checkpoint: Checkpoint,
    paths: DataPaths,
    months: Sequence[MonthPlan],
    *,
    run_id: str,
    select_fields: Sequence[str],
    page_size: int = MAX_SOCRATA_PAGE_SIZE,
    now: datetime | None = None,
) -> BackfillResult:
    """Run every incomplete detail month in order, resuming from the checkpoint."""

    _require_run_id(run_id)
    timestamp = now or datetime.now(timezone.utc)
    if timestamp.tzinfo is None:
        raise ValueError("now must be timezone-aware")

    completed: list[MonthResult] = []
    skipped: list[str] = []
    warnings: list[str] = []
    for month in months:
        key = month_key(month.month)
        if key in checkpoint.completed_months:
            logger.info("%s: already complete, skipping", key)
            _clear_month_staging(paths, key)
            skipped.append(key)
            continue
        logger.info("%s: fetching", key)
        try:
            result = backfill_month(
                client,
                checkpoint,
                paths,
                month,
                run_id=run_id,
                select_fields=select_fields,
                page_size=page_size,
                now=timestamp,
            )
        except KeyboardInterrupt as exc:
            raise BackfillInterrupted(
                _partial_result(run_id, completed, skipped, warnings)
            ) from exc
        except Exception as exc:
            raise BackfillRunError(
                exc,
                _partial_result(run_id, completed, skipped, warnings),
            ) from exc
        completed.append(result)
        logger.info("%s: committed %s rows", key, result.rows_written)
        warnings.extend(f"{key}: {warning}" for warning in result.warnings)
        if result.rows_written == 0:
            warnings.append(f"{key}: month returned no rows")

    return BackfillResult(
        run_id=run_id,
        completed=tuple(completed),
        skipped=tuple(skipped),
        warnings=tuple(warnings),
    )


def run_snapshot(
    client: SocrataClient,
    checkpoint: Checkpoint,
    paths: DataPaths,
    snapshot: SnapshotPlan,
    *,
    select_fields: Sequence[str],
    page_size: int = MAX_SOCRATA_PAGE_SIZE,
    now: datetime | None = None,
) -> SnapshotResult:
    """Fetch pre-window open rows and atomically replace the snapshot."""

    timestamp = now or datetime.now(timezone.utc)
    if timestamp.tzinfo is None:
        raise ValueError("now must be timezone-aware")
    if checkpoint.snapshot_status == "complete":
        raise ValueError("open snapshot is already complete")
    if not snapshot.months:
        raise ValueError("snapshot needs at least one month")
    history_start = validate_snapshot_plan(snapshot, checkpoint)

    timestamp = max(timestamp, checkpoint.updated_at)
    check_history_start(client, history_start)

    checkpoint.snapshot_status = "in_progress"
    checkpoint.save(paths.state_dir / "checkpoint.json", updated_at=timestamp)

    frames: list[pd.DataFrame] = []
    warnings: list[str] = []
    expected_rows = 0
    fetched_rows = 0
    unique_ids = 0
    months_run = 0
    for month in snapshot.months:
        start, end = month_bounds(month)
        plan = MonthPlan(
            month=month,
            partition_path=paths.open_snapshot,
            count_start=start,
            count_end=end,
        )
        logger.info("snapshot %s: fetching open rows", month_key(month))
        try:
            batch = fetch_month(
                client,
                plan,
                select_fields=select_fields,
                page_size=page_size,
                ingested_at=timestamp,
                open_only=True,
                daily_counts=False,
            )
        except KeyboardInterrupt as exc:
            raise SnapshotInterrupted(
                _snapshot_result(
                    paths,
                    months_run=months_run,
                    expected_rows=expected_rows,
                    fetched_rows=fetched_rows,
                    unique_ids=unique_ids,
                    rows_written=0,
                    warnings=warnings,
                    committed=False,
                )
            ) from exc
        except Exception as exc:
            raise SnapshotRunError(
                exc,
                _snapshot_result(
                    paths,
                    months_run=months_run,
                    expected_rows=expected_rows,
                    fetched_rows=fetched_rows,
                    unique_ids=unique_ids,
                    rows_written=0,
                    warnings=warnings,
                    committed=False,
                ),
            ) from exc
        months_run += 1
        if not batch.frame.empty:
            frames.append(batch.frame)
        expected_rows += batch.expected_rows
        fetched_rows += batch.fetched_rows
        unique_ids += batch.unique_ids
        warnings.extend(
            warning
            for warning in batch.warnings
            if "currently open" not in warning
        )

    if frames:
        combined = pd.concat(frames, ignore_index=True)
        combined, duplicates = dedupe_latest(combined)
        if duplicates:
            warnings.append(
                f"{duplicates} duplicate unique_key row(s) collapsed"
            )
    else:
        combined = clean_page([], select_fields)[0]

    rows_written = len(combined)
    try:
        replace_snapshot(
            paths,
            combined,
            snapshot.detail_start,
            history_start,
        )
    except KeyboardInterrupt as exc:
        raise SnapshotInterrupted(
            _snapshot_result(
                paths,
                months_run=len(snapshot.months),
                expected_rows=expected_rows,
                fetched_rows=fetched_rows,
                unique_ids=unique_ids,
                rows_written=0,
                warnings=warnings,
                committed=False,
            )
        ) from exc
    except Exception as exc:
        raise SnapshotRunError(
            exc,
            _snapshot_result(
                paths,
                months_run=len(snapshot.months),
                expected_rows=expected_rows,
                fetched_rows=fetched_rows,
                unique_ids=unique_ids,
                rows_written=0,
                warnings=warnings,
                committed=False,
            ),
        ) from exc
    try:
        checkpoint.mark_snapshot_complete(updated_at=timestamp)
        checkpoint.save(
            paths.state_dir / "checkpoint.json", updated_at=timestamp
        )
    except KeyboardInterrupt as exc:
        raise SnapshotInterrupted(
            _snapshot_result(
                paths,
                months_run=len(snapshot.months),
                expected_rows=expected_rows,
                fetched_rows=fetched_rows,
                unique_ids=unique_ids,
                rows_written=rows_written,
                warnings=warnings,
                committed=True,
            )
        ) from exc
    except Exception as exc:
        raise SnapshotRunError(
            exc,
            _snapshot_result(
                paths,
                months_run=len(snapshot.months),
                expected_rows=expected_rows,
                fetched_rows=fetched_rows,
                unique_ids=unique_ids,
                rows_written=rows_written,
                warnings=warnings,
                committed=True,
            ),
        ) from exc
    logger.info("snapshot: wrote %s open rows", rows_written)

    return _snapshot_result(
        paths,
        months_run=len(snapshot.months),
        expected_rows=expected_rows,
        fetched_rows=fetched_rows,
        unique_ids=unique_ids,
        rows_written=rows_written,
        warnings=warnings,
        committed=True,
    )


def execute_backfill(
    client: SocrataClient,
    checkpoint: Checkpoint,
    paths: DataPaths,
    months: Sequence[MonthPlan],
    *,
    run_id: str | None = None,
    select_fields: Sequence[str],
    page_size: int = MAX_SOCRATA_PAGE_SIZE,
    started_at: datetime | None = None,
    source_updated_at: datetime | None = None,
    snapshot: SnapshotPlan | None = None,
    catch_up: bool = True,
    overlap_minutes: int = DEFAULT_OVERLAP_MINUTES,
    catchup_page_size: int = CATCHUP_PAGE_SIZE,
    catchup_memory_limit_mb: int = DEFAULT_CATCHUP_MEMORY_LIMIT_MB,
) -> BackfillResult:
    """Run detail, optional snapshot, and optional catch-up, recording history.

    Assumes one writer per data directory; there is no cross-process lock.
    """

    timestamp = started_at or datetime.now(timezone.utc)
    if timestamp.tzinfo is None:
        raise ValueError("started_at must be timezone-aware")
    if snapshot is not None and catch_up:
        validate_full_backfill_shape(
            months,
            checkpoint.detail_start,
            snapshot.history_start,
        )
    window_start, window_end = _window_bounds(months)
    counts = {"months_planned": len(months)}
    if snapshot is not None:
        counts["snapshot_months_planned"] = len(snapshot.months)

    history_path = paths.state_dir / "runs.json"
    history = RunHistory.load(history_path)
    _recover_pending_run(
        history,
        history_path,
        paths.state_dir / "pending_run.json",
    )
    if run_id is None:
        run_id = new_run_id(
            now=timestamp,
            existing=[record.run_id for record in history.records],
        )
    else:
        _require_run_id(run_id)
        if any(item.run_id == run_id for item in history.records):
            raise CheckpointError(f"Duplicate run_id {run_id!r}")

    stale = [
        item for item in history.records if item.status == "running"
    ]
    for stale_record in stale:
        stale_record.status = "failed"
        stale_record.finished_at = max(timestamp, stale_record.started_at)
        stale_record.errors.append("interrupted before finish")
    if stale:
        history.save(history_path)

    record = RunRecord(
        run_id=run_id,
        command="backfill",
        status="running",
        started_at=timestamp,
        source_updated_at=source_updated_at,
        window_start=window_start,
        window_end=window_end,
        counts=counts,
    )
    history.append(record)
    history.save(history_path)

    detail_result: BackfillResult | None = None
    snapshot_result: SnapshotResult | None = None
    try:
        if checkpoint.backfill_status == "complete" and snapshot is not None:
            _verify_complete_curated_state(
                paths,
                checkpoint,
                months,
                snapshot.history_start,
            )
        if snapshot is not None and checkpoint.snapshot_status != "complete":
            validate_snapshot_plan(snapshot, checkpoint)
            check_history_start(client, snapshot.history_start)
        detail_result = run_backfill(
            client,
            checkpoint,
            paths,
            months,
            run_id=run_id,
            select_fields=select_fields,
            page_size=page_size,
            now=timestamp,
        )
        if snapshot is not None and checkpoint.snapshot_status != "complete":
            snapshot_result = run_snapshot(
                client,
                checkpoint,
                paths,
                snapshot,
                select_fields=select_fields,
                page_size=page_size,
                now=timestamp,
            )

        catchup_result = None
        if (
            catch_up
            and snapshot is not None
            and checkpoint.snapshot_status == "complete"
            and checkpoint.backfill_status != "complete"
        ):
            missing_months = _missing_planned_months(checkpoint, months)
            if missing_months:
                raise IngestError(
                    "catch-up requires every planned month to be complete: "
                    + ", ".join(missing_months)
                )
            catchup_result = run_catchup(
                client,
                checkpoint,
                paths,
                history_start=snapshot.history_start,
                select_fields=select_fields,
                overlap_minutes=overlap_minutes,
                page_size=catchup_page_size,
                memory_limit_mb=catchup_memory_limit_mb,
                now=timestamp,
            )
            try:
                checkpoint.mark_catchup(
                    catchup_result.window_start,
                    catchup_result.window_end,
                    updated_at=timestamp,
                )
                checkpoint.mark_incremental(
                    catchup_result.window_end,
                    run_id,
                    updated_at=timestamp,
                )
                checkpoint.mark_backfill_complete(updated_at=timestamp)
                checkpoint.save(
                    paths.state_dir / "checkpoint.json",
                    updated_at=timestamp,
                )
            except Exception as exc:
                raise CatchupRunError(exc, catchup_result) from exc
        if snapshot_result is None and catchup_result is None:
            result = detail_result
        else:
            result = BackfillResult(
                run_id=detail_result.run_id,
                completed=detail_result.completed,
                skipped=detail_result.skipped,
                warnings=detail_result.warnings,
                snapshot=snapshot_result,
                catchup=catchup_result,
            )
    except BackfillInterrupted as exc:
        _apply_result(record, checkpoint, exc.result)
        record.status = "failed"
        record.finished_at = _finished_at(timestamp)
        record.errors = ["KeyboardInterrupt"]
        history.save(history_path)
        raise
    except SnapshotInterrupted as exc:
        if detail_result is not None:
            _apply_result(
                record,
                checkpoint,
                BackfillResult(
                    run_id=detail_result.run_id,
                    completed=detail_result.completed,
                    skipped=detail_result.skipped,
                    warnings=detail_result.warnings,
                    snapshot=exc.result,
                ),
            )
        record.status = "failed"
        record.finished_at = _finished_at(timestamp)
        record.errors = ["KeyboardInterrupt"]
        history.save(history_path)
        raise
    except SnapshotRunError as exc:
        if detail_result is not None:
            _apply_result(
                record,
                checkpoint,
                BackfillResult(
                    run_id=detail_result.run_id,
                    completed=detail_result.completed,
                    skipped=detail_result.skipped,
                    warnings=detail_result.warnings,
                    snapshot=exc.result,
                ),
            )
        record.status = "failed"
        record.finished_at = _finished_at(timestamp)
        record.errors = [f"{type(exc.cause).__name__}: {exc.cause}"]
        history.save(history_path)
        raise exc.cause
    except CatchupInterrupted as exc:
        if detail_result is not None:
            _apply_result(
                record,
                checkpoint,
                BackfillResult(
                    run_id=detail_result.run_id,
                    completed=detail_result.completed,
                    skipped=detail_result.skipped,
                    warnings=detail_result.warnings,
                    snapshot=snapshot_result,
                    catchup=exc.result,
                ),
            )
        record.status = "failed"
        record.finished_at = _finished_at(timestamp)
        record.errors = ["KeyboardInterrupt"]
        history.save(history_path)
        raise
    except CatchupRunError as exc:
        if detail_result is not None:
            _apply_result(
                record,
                checkpoint,
                BackfillResult(
                    run_id=detail_result.run_id,
                    completed=detail_result.completed,
                    skipped=detail_result.skipped,
                    warnings=detail_result.warnings,
                    snapshot=snapshot_result,
                    catchup=exc.result,
                ),
            )
        record.status = "failed"
        record.finished_at = _finished_at(timestamp)
        record.errors = [f"{type(exc.cause).__name__}: {exc.cause}"]
        history.save(history_path)
        raise exc.cause
    except BackfillRunError as exc:
        _apply_result(record, checkpoint, exc.result)
        record.status = "failed"
        record.finished_at = _finished_at(timestamp)
        record.errors = [f"{type(exc.cause).__name__}: {exc.cause}"]
        history.save(history_path)
        raise exc.cause
    except BaseException as exc:
        if detail_result is not None:
            _apply_result(record, checkpoint, detail_result)
        record.status = "failed"
        record.finished_at = _finished_at(timestamp)
        record.counts["months_total_completed"] = len(
            checkpoint.completed_months
        )
        record.errors = [
            f"{type(exc).__name__}: {exc}" if str(exc) else type(exc).__name__
        ]
        history.save(history_path)
        raise

    record.status = "succeeded"
    record.finished_at = _finished_at(timestamp)
    _apply_result(record, checkpoint, result)
    _save_history_with_pending(
        history,
        history_path,
        paths.state_dir / "pending_run.json",
        record,
    )
    return result


def _missing_planned_months(
    checkpoint: Checkpoint,
    months: Sequence[MonthPlan],
) -> list[str]:
    return [
        month_key(month.month)
        for month in months
        if month_key(month.month) not in checkpoint.completed_months
    ]


def _verify_complete_curated_state(
    paths: DataPaths,
    checkpoint: Checkpoint,
    months: Sequence[MonthPlan],
    history_start: date,
) -> None:
    missing_months = _missing_planned_months(checkpoint, months)
    if missing_months:
        raise ValidationError(
            "complete backfill is missing planned months: "
            + ", ".join(missing_months)
        )
    try:
        snapshot = read_snapshot(
            paths,
            checkpoint.detail_start,
            history_start,
        )
    except Exception as exc:
        raise ValidationError(
            f"open snapshot is invalid: {exc}"
        ) from exc
    if snapshot is None:
        raise ValidationError("open snapshot is missing")

    for month in months:
        path = month.partition_path
        if not path.is_file():
            raise ValidationError(
                f"partition {month_key(month.month)} is missing"
            )
        try:
            read_partition(path, month.month)
        except Exception as exc:
            raise ValidationError(
                f"partition {month_key(month.month)} is invalid: {exc}"
            ) from exc


def _snapshot_result(
    paths: DataPaths,
    *,
    months_run: int,
    expected_rows: int,
    fetched_rows: int,
    unique_ids: int,
    rows_written: int,
    warnings: Sequence[str],
    committed: bool,
) -> SnapshotResult:
    return SnapshotResult(
        snapshot_path=paths.open_snapshot,
        months_run=months_run,
        expected_rows=expected_rows,
        fetched_rows=fetched_rows,
        unique_ids=unique_ids,
        rows_written=rows_written,
        warnings=tuple(dict.fromkeys(warnings)),
        committed=committed,
    )


def _partial_result(
    run_id: str,
    completed: Sequence[MonthResult],
    skipped: Sequence[str],
    warnings: Sequence[str],
) -> BackfillResult:
    return BackfillResult(
        run_id=run_id,
        completed=tuple(completed),
        skipped=tuple(skipped),
        warnings=tuple(warnings),
    )


def _apply_result(
    record: RunRecord, checkpoint: Checkpoint, result: BackfillResult
) -> None:
    record.counts.update(
        {
            "months_run": len(result.completed),
            "months_skipped": len(result.skipped),
            "months_total_completed": len(checkpoint.completed_months),
            "fetched_rows": sum(item.fetched_rows for item in result.completed),
            "rows_written": sum(item.rows_written for item in result.completed),
            "unique_ids": sum(item.unique_ids for item in result.completed),
        }
    )
    record.warnings = list(result.warnings)
    record.outputs = [
        str(item.partition_path)
        for item in result.completed
        if item.rows_written > 0
    ]
    if result.snapshot is not None:
        counted = result.snapshot
        record.counts.update(
            {
                "snapshot_months_run": counted.months_run,
                "snapshot_expected_rows": counted.expected_rows,
                "snapshot_fetched_rows": counted.fetched_rows,
                "snapshot_unique_ids": counted.unique_ids,
                "snapshot_rows_written": counted.rows_written,
            }
        )
        if counted.committed:
            record.outputs.append(str(counted.snapshot_path))
        record.warnings.extend(
            f"snapshot: {warning}" for warning in counted.warnings
        )
    if result.catchup is not None:
        counted = result.catchup
        record.catchup_start = counted.window_start
        record.catchup_end = counted.window_end
        record.counts.update(
            {
                "catchup_expected_rows": counted.expected_rows,
                "catchup_fetched_rows": counted.fetched_rows,
                "catchup_unique_ids": counted.unique_ids,
                "catchup_duplicates_removed": counted.duplicates_removed,
                "catchup_attempts": counted.attempts,
                "catchup_memory_estimate_bytes": (
                    counted.memory_estimate_bytes
                ),
                "catchup_partitions": len(counted.partitions),
                "catchup_partition_rows_before": sum(
                    item.rows_before for item in counted.partitions
                ),
                "catchup_partition_rows_incoming": sum(
                    item.rows_incoming for item in counted.partitions
                ),
                "catchup_partition_rows_after": sum(
                    item.rows_after for item in counted.partitions
                ),
                "catchup_snapshot_before": counted.snapshot_before,
                "catchup_snapshot_after": counted.snapshot_after,
                "catchup_snapshot_incoming": counted.snapshot_incoming,
                "catchup_snapshot_closed": counted.snapshot_closed,
                "catchup_quarantined": counted.quarantined,
                "catchup_routing_complete": int(counted.routing_complete),
            }
        )
        record.outputs.extend(
            str(item.path) for item in counted.partitions
        )
        if not counted.routing_complete:
            record.outputs.extend(
                str(path)
                for path in counted.candidate_paths
                if str(path) not in record.outputs
            )
        if (
            counted.snapshot_path is not None
            and (counted.snapshot_incoming or counted.snapshot_closed)
            and str(counted.snapshot_path) not in record.outputs
        ):
            record.outputs.append(str(counted.snapshot_path))
        record.warnings.extend(
            f"catchup: {warning}" for warning in counted.warnings
        )


def _recover_pending_run(
    history: RunHistory,
    history_path: Path,
    pending_path: Path,
) -> None:
    if not pending_path.exists():
        return
    try:
        payload = json.loads(pending_path.read_text(encoding="utf-8"))
        record = RunRecord.from_dict(payload)
        if record.status != "succeeded":
            raise CheckpointError("pending run is not successful")
    except (OSError, json.JSONDecodeError, CheckpointError) as exc:
        raise CheckpointError(
            f"Could not recover pending run: {exc}"
        ) from exc

    for index, existing in enumerate(history.records):
        if existing.run_id == record.run_id:
            history.records[index] = record
            break
    else:
        history.append(record)
    history.save(history_path)
    pending_path.unlink(missing_ok=True)


def _write_pending_run(pending_path: Path, record: RunRecord) -> None:
    pending_path.parent.mkdir(parents=True, exist_ok=True)
    temp_path = pending_path.with_name(f".{pending_path.name}.tmp")
    try:
        temp_path.write_text(
            json.dumps(record.to_dict(), indent=2) + "\n",
            encoding="utf-8",
        )
        temp_path.replace(pending_path)
    finally:
        temp_path.unlink(missing_ok=True)


def _save_history_with_pending(
    history: RunHistory,
    history_path: Path,
    pending_path: Path,
    record: RunRecord,
) -> None:
    _write_pending_run(pending_path, record)
    try:
        history.save(history_path)
    except Exception:
        history.save(history_path)
    pending_path.unlink(missing_ok=True)


def _window_bounds(
    months: Sequence[MonthPlan],
) -> tuple[datetime | None, datetime | None]:
    if not months:
        return None, None
    return _as_utc(months[0].count_start), _as_utc(months[-1].count_end)


def _as_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=NYC_TZ).astimezone(timezone.utc)
    return value.astimezone(timezone.utc)


def _clear_month_staging(paths: DataPaths, key: str) -> None:
    if not paths.raw_backfill.exists():
        return
    for staging in paths.raw_backfill.glob(f"*/{key}"):
        shutil.rmtree(staging, ignore_errors=True)
    for run_dir in paths.raw_backfill.iterdir():
        try:
            run_dir.rmdir()
        except OSError:
            pass


def _finished_at(started_at: datetime) -> datetime:
    now = datetime.now(timezone.utc)
    return now if now >= started_at else started_at


def _count_created_days(
    client: SocrataClient,
    month: MonthPlan,
    *,
    open_only: bool = False,
) -> int:
    total = 0
    day_start = month.count_start
    while day_start < month.count_end:
        day_end = min(day_start + timedelta(days=1), month.count_end)
        total += client.count_created_window(
            day_start, day_end, open_only=open_only
        )
        day_start = day_end
    return total


def _write_summary(path: Path, payload: dict[str, Any]) -> None:
    path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
