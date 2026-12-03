"""Fixed-window catch-up execution and future incremental ingestion primitives."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Sequence

import pandas as pd

from .backfill import HISTORY_START
from .checkpoint import (
    Checkpoint,
    RunHistory,
    RunRecord,
    new_run_id,
    recover_pending_run,
    save_history_with_pending,
)
from .errors import IngestError, ValidationError
from .ingest import reconcile_ids, row_ids
from .marts import MartResult, build_monthly_volume
from .paths import DataPaths
from .periods import month_key, month_start
from .socrata import SocrataClient
from .store import (
    StoreValidation,
    UpsertResult,
    apply_changes,
    atomic_write_parquet,
    prune_raw_increments,
    validate_store,
)
from .validate import clean_page, dedupe_latest

logger = logging.getLogger(__name__)

CATCHUP_PAGE_SIZE = 5_000
CATCHUP_ATTEMPTS = 2


class ChangeFetchError(IngestError):
    """A fixed-window fetch failed with the work completed so far."""

    def __init__(
        self,
        message: str,
        *,
        expected_rows: int = 0,
        fetched_rows: int = 0,
        unique_ids: int = 0,
        duplicates_removed: int = 0,
        warnings: Sequence[str] = (),
        attempts: int = 1,
        memory_estimate_bytes: int = 0,
    ) -> None:
        super().__init__(message)
        self.expected_rows = expected_rows
        self.fetched_rows = fetched_rows
        self.unique_ids = unique_ids
        self.duplicates_removed = duplicates_removed
        self.warnings = tuple(warnings)
        self.attempts = attempts
        self.memory_estimate_bytes = memory_estimate_bytes


@dataclass(frozen=True)
class ChangeBatch:
    """Cleaned rows and source-count evidence for one updated window."""

    frame: pd.DataFrame
    expected_rows: int
    fetched_rows: int
    unique_ids: int
    duplicates_removed: int
    warnings: tuple[str, ...]
    attempts: int
    memory_estimate_bytes: int


@dataclass(frozen=True)
class CatchupResult:
    """Outcome of applying one catch-up window."""

    window_start: datetime
    window_end: datetime
    expected_rows: int
    fetched_rows: int
    unique_ids: int
    duplicates_removed: int
    attempts: int
    memory_estimate_bytes: int
    partitions: tuple[UpsertResult, ...] = ()
    snapshot_before: int = 0
    snapshot_after: int = 0
    snapshot_incoming: int = 0
    snapshot_closed: int = 0
    quarantined: int = 0
    routing_complete: bool = False
    snapshot_path: Path | None = None
    candidate_paths: tuple[Path, ...] = ()
    warnings: tuple[str, ...] = ()


class CatchupRunError(IngestError):
    """A catch-up failed after it may have routed part of its batch."""

    def __init__(self, cause: Exception, result: CatchupResult) -> None:
        super().__init__(str(cause))
        self.cause = cause
        self.result = result
        self.__cause__ = cause


class CatchupInterrupted(KeyboardInterrupt):
    """An interrupt carrying partial catch-up evidence."""

    def __init__(self, result: CatchupResult) -> None:
        super().__init__("catch-up interrupted")
        self.result = result


def check_history_start(
    client: SocrataClient, history_start: date
) -> None:
    """Fail if any still-open request predates the pinned history start."""

    cutoff = datetime(history_start.year, history_start.month, 1)
    backlog = client.count_open_before(cutoff)
    if backlog:
        raise IngestError(
            f"{backlog} open request(s) predate history start "
            f"{month_key(history_start)}; update the history start before "
            "building the snapshot"
        )


def _empty_frame(select_fields: Sequence[str]) -> pd.DataFrame:
    return clean_page([], select_fields)[0]


def _estimate_bytes(frame: pd.DataFrame, expected_rows: int) -> int:
    if frame.empty or expected_rows <= 0:
        return 0
    bytes_per_row = int(
        frame.memory_usage(deep=True).sum() / len(frame)
    )
    return bytes_per_row * expected_rows


def _candidate_paths(
    paths: DataPaths,
    frame: pd.DataFrame,
    detail_start: date,
) -> tuple[Path, ...]:
    if frame.empty:
        return ()
    created = pd.to_datetime(frame["created_date"])
    detail = created >= pd.Timestamp(detail_start)
    candidates: list[Path] = []
    for period in sorted(created.loc[detail].dt.to_period("M").unique()):
        candidates.append(
            paths.request_partition(date(period.year, period.month, 1))
        )
    pre_window = created.notna() & ~detail
    if pre_window.any():
        candidates.append(paths.open_snapshot)
    if created.isna().any():
        candidates.append(paths.quarantine)
    return tuple(dict.fromkeys(candidates))


def _clean_page(
    page: list[dict],
    select_fields: Sequence[str],
    *,
    ingested_at: datetime,
) -> tuple[pd.DataFrame, tuple[str, ...], int]:
    frame, result = clean_page(
        page,
        select_fields,
        ingested_at=ingested_at,
    )
    if not result.ok:
        raise ValidationError("; ".join(result.errors))
    return frame, tuple(result.warnings), result.duplicates_removed


def fetch_changes(
    client: SocrataClient,
    start: datetime,
    end: datetime,
    *,
    select_fields: Sequence[str],
    page_size: int = CATCHUP_PAGE_SIZE,
    memory_limit_mb: int = 1024,
    ingested_at: datetime | None = None,
) -> ChangeBatch:
    """Count, fetch, clean, and reconcile one updated window without writing."""

    if ":id" not in select_fields:
        raise ValueError("select_fields must include ':id'")
    if start.tzinfo is None or end.tzinfo is None:
        raise ValueError("start and end must be timezone-aware")
    if start >= end:
        raise ValueError("start must be earlier than end")
    if not 1 <= page_size <= 50_000:
        raise ValueError("page_size must be between 1 and 50000")
    if memory_limit_mb < 1:
        raise ValueError("memory_limit_mb must be positive")

    fetched_at = ingested_at or datetime.now(timezone.utc)
    last_errors: list[str] = []
    last_expected_rows = 0
    last_fetched_rows = 0
    last_unique_ids = 0
    last_duplicates_removed = 0
    last_warnings: list[str] = []
    last_memory_estimate_bytes = 0

    for attempt in range(1, CATCHUP_ATTEMPTS + 1):
        try:
            expected_rows = client.count_updated_window(start, end)
        except Exception as exc:
            raise ChangeFetchError(
                str(exc), attempts=attempt
            ) from exc
        last_expected_rows = expected_rows
        pages = client.iter_updated_window(
            start,
            end,
            select_fields,
            page_size=page_size,
        )
        first_page = next(pages, None)
        if first_page is None:
            if expected_rows == 0:
                return ChangeBatch(
                    frame=_empty_frame(select_fields),
                    expected_rows=expected_rows,
                    fetched_rows=0,
                    unique_ids=0,
                    duplicates_removed=0,
                    warnings=(),
                    attempts=attempt,
                    memory_estimate_bytes=0,
                )
            last_errors = [
                f"source count is {expected_rows} but no rows were returned"
            ]
            last_expected_rows = expected_rows
            last_fetched_rows = 0
            last_unique_ids = 0
            last_duplicates_removed = 0
            last_warnings = []
            last_memory_estimate_bytes = 0
            logger.warning(
                "catch-up reconciliation mismatch on attempt %s/%s: %s",
                attempt,
                CATCHUP_ATTEMPTS,
                "; ".join(last_errors),
            )
            continue

        frames: list[pd.DataFrame] = []
        ids: list[str] = []
        warnings: list[str] = []
        duplicates_removed = 0
        memory_estimate_bytes = 0
        try:
            first_frame, first_warnings, first_duplicates = _clean_page(
                first_page,
                select_fields,
                ingested_at=fetched_at,
            )
            first_ids = row_ids(first_page)
            memory_estimate_bytes = _estimate_bytes(
                first_frame, expected_rows
            )
            if memory_estimate_bytes > memory_limit_mb * 1024 * 1024:
                raise ChangeFetchError(
                    "catch-up memory preflight estimated "
                    f"{memory_estimate_bytes} bytes for "
                    f"{expected_rows} rows, above the "
                    f"{memory_limit_mb} MB limit",
                    expected_rows=expected_rows,
                    fetched_rows=len(first_ids),
                    unique_ids=len(set(first_ids)),
                    duplicates_removed=first_duplicates,
                    warnings=first_warnings,
                    attempts=attempt,
                    memory_estimate_bytes=memory_estimate_bytes,
                )
            frames.append(first_frame)
            ids.extend(first_ids)
            warnings.extend(first_warnings)
            duplicates_removed += first_duplicates

            for page in pages:
                frame, page_warnings, page_duplicates = _clean_page(
                    page,
                    select_fields,
                    ingested_at=fetched_at,
                )
                frames.append(frame)
                ids.extend(row_ids(page))
                warnings.extend(page_warnings)
                duplicates_removed += page_duplicates
        except ChangeFetchError:
            raise
        except ValidationError as exc:
            raise ChangeFetchError(
                str(exc),
                expected_rows=expected_rows,
                fetched_rows=len(ids),
                unique_ids=len(set(ids)),
                duplicates_removed=duplicates_removed,
                warnings=warnings,
                attempts=attempt,
                memory_estimate_bytes=memory_estimate_bytes,
            ) from exc
        except Exception as exc:
            raise ChangeFetchError(
                str(exc),
                expected_rows=expected_rows,
                fetched_rows=len(ids),
                unique_ids=len(set(ids)),
                duplicates_removed=duplicates_removed,
                warnings=warnings,
                attempts=attempt,
                memory_estimate_bytes=memory_estimate_bytes,
            ) from exc

        combined = pd.concat(frames, ignore_index=True)
        combined, global_duplicates = dedupe_latest(combined)
        duplicates_removed += global_duplicates
        report = reconcile_ids(ids, expected_rows)
        if report["ok"]:
            return ChangeBatch(
                frame=combined,
                expected_rows=expected_rows,
                fetched_rows=int(report["fetched_rows"]),
                unique_ids=int(report["unique_ids"]),
                duplicates_removed=duplicates_removed,
                warnings=tuple(dict.fromkeys(warnings)),
                attempts=attempt,
                memory_estimate_bytes=memory_estimate_bytes,
            )

        last_errors = list(report["errors"])
        last_fetched_rows = int(report["fetched_rows"])
        last_unique_ids = int(report["unique_ids"])
        last_duplicates_removed = duplicates_removed
        last_warnings = warnings
        last_memory_estimate_bytes = memory_estimate_bytes
        logger.warning(
            "catch-up reconciliation mismatch on attempt %s/%s: %s",
            attempt,
            CATCHUP_ATTEMPTS,
            "; ".join(last_errors),
        )

    raise ChangeFetchError(
        "catch-up reconciliation failed after "
        f"{CATCHUP_ATTEMPTS} attempts: " + "; ".join(last_errors),
        expected_rows=last_expected_rows,
        fetched_rows=last_fetched_rows,
        unique_ids=last_unique_ids,
        duplicates_removed=last_duplicates_removed,
        warnings=last_warnings,
        attempts=CATCHUP_ATTEMPTS,
        memory_estimate_bytes=last_memory_estimate_bytes,
    )


def _result(
    *,
    start: datetime,
    end: datetime,
    batch: ChangeBatch | None,
    partitions: tuple[UpsertResult, ...] = (),
    snapshot_before: int = 0,
    snapshot_after: int = 0,
    snapshot_incoming: int = 0,
    snapshot_closed: int = 0,
    quarantined: int = 0,
    routing_complete: bool = False,
    snapshot_path: Path | None = None,
    candidate_paths: Sequence[Path] = (),
    warnings: Sequence[str] = (),
) -> CatchupResult:
    return CatchupResult(
        window_start=start,
        window_end=end,
        expected_rows=batch.expected_rows if batch is not None else 0,
        fetched_rows=batch.fetched_rows if batch is not None else 0,
        unique_ids=batch.unique_ids if batch is not None else 0,
        duplicates_removed=(
            batch.duplicates_removed if batch is not None else 0
        ),
        attempts=batch.attempts if batch is not None else 1,
        memory_estimate_bytes=(
            batch.memory_estimate_bytes if batch is not None else 0
        ),
        partitions=partitions,
        snapshot_before=snapshot_before,
        snapshot_after=snapshot_after,
        snapshot_incoming=snapshot_incoming,
        snapshot_closed=snapshot_closed,
        quarantined=quarantined,
        routing_complete=routing_complete,
        snapshot_path=snapshot_path,
        candidate_paths=tuple(candidate_paths),
        warnings=tuple(dict.fromkeys(warnings)),
    )


def _fetch_result(
    *,
    start: datetime,
    end: datetime,
    error: ChangeFetchError,
) -> CatchupResult:
    return CatchupResult(
        window_start=start,
        window_end=end,
        expected_rows=error.expected_rows,
        fetched_rows=error.fetched_rows,
        unique_ids=error.unique_ids,
        duplicates_removed=error.duplicates_removed,
        attempts=error.attempts,
        memory_estimate_bytes=error.memory_estimate_bytes,
        warnings=error.warnings,
        routing_complete=False,
    )


def _catchup_end(client: SocrataClient) -> datetime:
    """Return the newest source time the catch-up must include."""

    end = client.source_updated_at(client.metadata())
    latest = client.latest_updated_at()
    if latest is not None and latest > end:
        # ``rowsUpdatedAt`` can precede the rows from the same publication;
        # fetch through the actual newest row or the tail is silently lost.
        return latest
    return end


def run_catchup(
    client: SocrataClient,
    checkpoint: Checkpoint,
    paths: DataPaths,
    *,
    history_start: date,
    select_fields: Sequence[str],
    overlap_minutes: int = 15,
    page_size: int = CATCHUP_PAGE_SIZE,
    memory_limit_mb: int = 1024,
    now: datetime | None = None,
) -> CatchupResult:
    """Fetch and apply the backfill catch-up window without advancing state."""

    if history_start != month_start(history_start):
        raise ValueError("history_start must be the first day of a month")
    if history_start >= checkpoint.detail_start:
        raise ValueError("history_start must be before detail_start")
    if overlap_minutes < 0:
        raise ValueError("overlap_minutes must not be negative")
    if checkpoint.backfill_started_at is None:
        raise IngestError("checkpoint has no backfill_started_at")
    if checkpoint.snapshot_status != "complete":
        raise IngestError("catch-up requires a complete snapshot")

    timestamp = now or datetime.now(timezone.utc)
    if timestamp.tzinfo is None:
        raise ValueError("now must be timezone-aware")
    timestamp = max(timestamp, checkpoint.updated_at)
    start = checkpoint.backfill_started_at - timedelta(
        minutes=overlap_minutes
    )
    if not paths.open_snapshot.is_file():
        result = _result(start=start, end=start, batch=None)
        raise CatchupRunError(
            IngestError(
                "catch-up requires the complete open snapshot file"
            ),
            result,
        )
    try:
        end = _catchup_end(client)
    except Exception as exc:
        result = _result(start=start, end=start, batch=None)
        raise CatchupRunError(exc, result) from exc
    if end <= start:
        # Keep the partial result monotonic: a failed run record must be valid.
        result = _result(
            start=start,
            end=start,
            batch=None,
        )
        raise CatchupRunError(
            IngestError("source update time is not after catch-up start"),
            result,
        )

    try:
        batch = fetch_changes(
            client,
            start,
            end,
            select_fields=select_fields,
            page_size=page_size,
            memory_limit_mb=memory_limit_mb,
            ingested_at=timestamp,
        )
    except KeyboardInterrupt as exc:
        raise CatchupInterrupted(
            _result(start=start, end=end, batch=None)
        ) from exc
    except ChangeFetchError as exc:
        raise CatchupRunError(
            exc,
            _fetch_result(start=start, end=end, error=exc),
        ) from exc

    created = pd.to_datetime(batch.frame["created_date"])
    pre_history_open = (created < pd.Timestamp(history_start)) & (
        batch.frame["closed_date"].isna()
    )
    if pre_history_open.any():
        cause = IngestError(
            "catch-up batch contains a pre-history open request"
        )
        raise CatchupRunError(
            cause,
            _result(start=start, end=end, batch=batch),
        ) from cause

    try:
        check_history_start(client, history_start)
    except KeyboardInterrupt as exc:
        raise CatchupInterrupted(
            _result(start=start, end=end, batch=batch)
        ) from exc
    except Exception as exc:
        raise CatchupRunError(
            exc,
            _result(start=start, end=end, batch=batch),
        ) from exc

    candidates = _candidate_paths(
        paths,
        batch.frame,
        checkpoint.detail_start,
    )
    try:
        applied = apply_changes(
            paths,
            batch.frame,
            checkpoint.detail_start,
            history_start=history_start,
        )
    except KeyboardInterrupt as exc:
        raise CatchupInterrupted(
            _result(
                start=start,
                end=end,
                batch=batch,
                candidate_paths=candidates,
            )
        ) from exc
    except Exception as exc:
        raise CatchupRunError(
            exc,
            _result(
                start=start,
                end=end,
                batch=batch,
                candidate_paths=candidates,
            ),
        ) from exc

    return _result(
        start=start,
        end=end,
        batch=batch,
        partitions=applied.partitions,
        snapshot_before=applied.snapshot_before,
        snapshot_after=applied.snapshot_after,
        snapshot_incoming=applied.snapshot_incoming,
        snapshot_closed=applied.snapshot_closed,
        quarantined=applied.quarantined,
        routing_complete=True,
        snapshot_path=paths.open_snapshot,
        candidate_paths=candidates,
        warnings=batch.warnings,
    )


RAW_SUCCESS_MARKER = "_SUCCESS"


@dataclass(frozen=True)
class UpdateResult:
    """Outcome of one successful fixed-window update."""

    run_id: str
    window_start: datetime
    window_end: datetime
    expected_rows: int
    fetched_rows: int
    unique_ids: int
    duplicates_removed: int
    attempts: int
    memory_estimate_bytes: int
    partitions: tuple[UpsertResult, ...]
    snapshot_before: int
    snapshot_after: int
    snapshot_incoming: int
    snapshot_closed: int
    quarantined: int
    routing_complete: bool
    raw_path: Path | None
    mart: MartResult
    store: StoreValidation
    watermark: datetime
    warnings: tuple[str, ...]
    candidate_paths: tuple[Path, ...]


def require_update_ready(checkpoint: Checkpoint, paths: DataPaths) -> None:
    """Fail closed unless a completed backfill and snapshot are present."""

    if checkpoint.backfill_status != "complete":
        raise IngestError(
            "update requires a completed backfill; run backfill first"
        )
    if checkpoint.snapshot_status != "complete":
        raise IngestError("update requires a complete open snapshot")
    if checkpoint.catchup_start is None or checkpoint.catchup_end is None:
        raise IngestError("update requires recorded catch-up bounds")
    if checkpoint.incremental_watermark is None:
        raise IngestError("update requires an incremental watermark")
    if not paths.open_snapshot.is_file():
        raise IngestError("update requires the complete open snapshot file")


def resolve_update_window(
    client: SocrataClient,
    checkpoint: Checkpoint,
    *,
    overlap_minutes: int,
) -> tuple[datetime, datetime]:
    """Return the fixed update window without writing anything."""

    if checkpoint.incremental_watermark is None:
        raise IngestError("update requires an incremental watermark")
    if overlap_minutes < 0:
        raise ValueError("overlap_minutes must not be negative")
    watermark = checkpoint.incremental_watermark
    if watermark.tzinfo is None:
        raise ValueError("incremental_watermark must be timezone-aware")
    start = watermark - timedelta(minutes=overlap_minutes)
    end = _catchup_end(client)
    if end < watermark:
        raise IngestError(
            "source update time "
            f"{end.isoformat()} is before the checkpoint watermark "
            f"{watermark.isoformat()}; refusing to move the watermark "
            "backward"
        )
    return start, end


def _write_raw_batch(
    paths: DataPaths,
    run_id: str,
    frame: pd.DataFrame,
) -> Path:
    path = paths.raw_increments / run_id / "changes.parquet"
    atomic_write_parquet(frame, path)
    return path


def _mark_raw_success(raw_path: Path) -> None:
    marker = raw_path.parent / RAW_SUCCESS_MARKER
    marker.write_text(raw_path.parent.name + "\n", encoding="utf-8")


def _zero_counts() -> dict[str, int]:
    return {
        "expected_rows": 0,
        "fetched_rows": 0,
        "unique_ids": 0,
        "duplicates_removed": 0,
        "attempts": 0,
        "memory_estimate_bytes": 0,
        "partitions": 0,
        "partition_rows_before": 0,
        "partition_rows_incoming": 0,
        "partition_rows_after": 0,
        "snapshot_before": 0,
        "snapshot_after": 0,
        "snapshot_incoming": 0,
        "snapshot_closed": 0,
        "quarantined": 0,
        "routing_complete": 0,
    }


def _batch_counts(batch: ChangeBatch) -> dict[str, int]:
    counts = _zero_counts()
    counts.update(
        {
            "expected_rows": batch.expected_rows,
            "fetched_rows": batch.fetched_rows,
            "unique_ids": batch.unique_ids,
            "duplicates_removed": batch.duplicates_removed,
            "attempts": batch.attempts,
            "memory_estimate_bytes": batch.memory_estimate_bytes,
        }
    )
    return counts


def _routing_counts(applied: object) -> dict[str, int]:
    counts = _zero_counts()
    counts.update(
        {
            "partitions": len(applied.partitions),
            "partition_rows_before": sum(
                item.rows_before for item in applied.partitions
            ),
            "partition_rows_incoming": sum(
                item.rows_incoming for item in applied.partitions
            ),
            "partition_rows_after": sum(
                item.rows_after for item in applied.partitions
            ),
            "snapshot_before": applied.snapshot_before,
            "snapshot_after": applied.snapshot_after,
            "snapshot_incoming": applied.snapshot_incoming,
            "snapshot_closed": applied.snapshot_closed,
            "quarantined": applied.quarantined,
            "routing_complete": 1,
        }
    )
    return counts


def _applied_counts(
    applied: object,
    mart: MartResult,
    store: StoreValidation,
) -> dict[str, int]:
    counts = _routing_counts(applied)
    counts["mart_rows"] = mart.rows
    counts["store_detail_rows"] = store.partition_rows
    return counts


def _fail_update(
    record: RunRecord,
    history: RunHistory,
    history_path: Path,
    error: Exception,
    *,
    counts: dict[str, int] | None = None,
) -> None:
    record.status = "failed"
    record.finished_at = max(datetime.now(timezone.utc), record.started_at)
    if counts:
        record.counts.update(counts)
    record.errors.append(f"{type(error).__name__}: {error}")
    history.save(history_path)


def run_update(
    client: SocrataClient,
    checkpoint: Checkpoint,
    paths: DataPaths,
    *,
    dataset_id: str,
    schema_hash: str,
    select_fields: Sequence[str],
    overlap_minutes: int = 15,
    page_size: int = CATCHUP_PAGE_SIZE,
    memory_limit_mb: int = 1024,
    raw_retention_days: int = 60,
    now: datetime | None = None,
    run_id: str | None = None,
) -> UpdateResult:
    """Apply one fixed update window, rebuild the mart, and advance state.

    ``dataset_id`` and ``schema_hash`` are the live contract identity; a
    checkpoint from another dataset or schema is rejected before any fetch.
    The detail anchor is checkpoint-owned here and is not re-derived. The mart is
    rebuilt before final store validation, as the approved Phase 2 sequence
    specifies; a validation failure keeps that mart on disk for the retry to
    overwrite, and ``status`` gates on validation.
    """

    require_update_ready(checkpoint, paths)
    checkpoint.require_compatible(
        dataset_id=dataset_id,
        schema_hash=schema_hash,
        detail_start=checkpoint.detail_start,
    )
    if raw_retention_days < 0:
        raise ValueError("raw_retention_days must not be negative")
    start, end = resolve_update_window(
        client,
        checkpoint,
        overlap_minutes=overlap_minutes,
    )
    timestamp = now or datetime.now(timezone.utc)
    if timestamp.tzinfo is None:
        raise ValueError("now must be timezone-aware")
    timestamp = max(timestamp, checkpoint.updated_at)

    history_path = paths.state_dir / "runs.json"
    pending_path = paths.state_dir / "pending_run.json"
    history = RunHistory.load(history_path)
    recover_pending_run(history, history_path, pending_path)
    if run_id is None:
        run_id = new_run_id(
            now=timestamp,
            existing=[record.run_id for record in history.records],
        )
    elif not run_id or any(
        record.run_id == run_id for record in history.records
    ):
        raise IngestError(f"Duplicate or empty run_id {run_id!r}")

    stale = [record for record in history.records if record.status == "running"]
    for stale_record in stale:
        stale_record.status = "failed"
        stale_record.finished_at = max(timestamp, stale_record.started_at)
        stale_record.errors.append("interrupted before finish")
    if stale:
        history.save(history_path)

    record = RunRecord(
        run_id=run_id,
        command="update",
        status="running",
        started_at=timestamp,
        source_updated_at=end,
        window_start=start,
        window_end=end,
    )
    history.append(record)
    history.save(history_path)

    if start >= end:
        # A zero-overlap update at an unchanged watermark has an empty window.
        batch = ChangeBatch(
            frame=_empty_frame(select_fields),
            expected_rows=0,
            fetched_rows=0,
            unique_ids=0,
            duplicates_removed=0,
            warnings=(),
            attempts=1,
            memory_estimate_bytes=0,
        )
    else:
        try:
            batch = fetch_changes(
                client,
                start,
                end,
                select_fields=select_fields,
                page_size=page_size,
                memory_limit_mb=memory_limit_mb,
                ingested_at=timestamp,
            )
        except ChangeFetchError as exc:
            _fail_update(
                record,
                history,
                history_path,
                exc,
                counts={
                    "expected_rows": exc.expected_rows,
                    "fetched_rows": exc.fetched_rows,
                    "unique_ids": exc.unique_ids,
                    "duplicates_removed": exc.duplicates_removed,
                    "attempts": exc.attempts,
                    "memory_estimate_bytes": exc.memory_estimate_bytes,
                    "routing_complete": 0,
                },
            )
            raise
        except KeyboardInterrupt as exc:
            _fail_update(record, history, history_path, exc)
            raise

    counts = _batch_counts(batch)
    if not batch.frame.empty:
        created = pd.to_datetime(batch.frame["created_date"])
        pre_history_open = (created < pd.Timestamp(HISTORY_START)) & (
            batch.frame["closed_date"].isna()
        )
        if pre_history_open.any():
            error = IngestError(
                "update batch contains a pre-history open request"
            )
            _fail_update(record, history, history_path, error, counts=counts)
            raise error

    if not batch.frame.empty:
        try:
            check_history_start(client, HISTORY_START)
        except Exception as exc:
            _fail_update(record, history, history_path, exc, counts=counts)
            raise

    raw_path: Path | None = None
    if not batch.frame.empty:
        try:
            raw_path = _write_raw_batch(paths, run_id, batch.frame)
        except Exception as exc:
            _fail_update(record, history, history_path, exc, counts=counts)
            raise

    candidates = _candidate_paths(paths, batch.frame, checkpoint.detail_start)
    try:
        applied = apply_changes(
            paths,
            batch.frame,
            checkpoint.detail_start,
            history_start=HISTORY_START,
        )
    except Exception as exc:
        record.outputs.extend(str(path) for path in candidates)
        _fail_update(record, history, history_path, exc, counts=counts)
        raise

    try:
        mart = build_monthly_volume(paths, built_at=timestamp)
        store = validate_store(paths, checkpoint.detail_start, HISTORY_START)
    except Exception as exc:
        _fail_update(
            record,
            history,
            history_path,
            exc,
            counts={**counts, **_routing_counts(applied)},
        )
        raise
    if not store.ok:
        error = ValidationError("; ".join(store.problems))
        _fail_update(
            record,
            history,
            history_path,
            error,
            counts={
                **counts,
                **_routing_counts(applied),
                "mart_rows": mart.rows,
            },
        )
        raise error

    success_counts = {**counts, **_applied_counts(applied, mart, store)}
    finished = max(datetime.now(timezone.utc), timestamp)
    try:
        checkpoint.mark_incremental(end, run_id, updated_at=finished)
        checkpoint.save(paths.state_dir / "checkpoint.json")
    except Exception as exc:
        _fail_update(record, history, history_path, exc, counts=success_counts)
        raise

    warnings = list(batch.warnings)
    if raw_path is not None:
        try:
            _mark_raw_success(raw_path)
        except OSError as exc:
            warnings.append(f"could not mark raw batch successful: {exc}")
    try:
        pruned = prune_raw_increments(
            paths,
            retention_days=raw_retention_days,
            current_run_id=run_id,
            now=timestamp,
        )
    except Exception as exc:
        warnings.append(f"raw retention failed: {exc}")
    else:
        warnings.extend(pruned.errors)

    record.status = "succeeded"
    record.finished_at = finished
    record.counts.update(success_counts)
    if raw_path is not None:
        record.outputs.append(str(raw_path))
    record.outputs.extend(str(item.path) for item in applied.partitions)
    if applied.snapshot_incoming or applied.snapshot_closed:
        record.outputs.append(str(paths.open_snapshot))
    record.outputs.append(str(mart.path))
    record.warnings.extend(warnings)
    save_history_with_pending(history, history_path, pending_path, record)

    return UpdateResult(
        run_id=run_id,
        window_start=start,
        window_end=end,
        expected_rows=batch.expected_rows,
        fetched_rows=batch.fetched_rows,
        unique_ids=batch.unique_ids,
        duplicates_removed=batch.duplicates_removed,
        attempts=batch.attempts,
        memory_estimate_bytes=batch.memory_estimate_bytes,
        partitions=applied.partitions,
        snapshot_before=applied.snapshot_before,
        snapshot_after=applied.snapshot_after,
        snapshot_incoming=applied.snapshot_incoming,
        snapshot_closed=applied.snapshot_closed,
        quarantined=applied.quarantined,
        routing_complete=True,
        raw_path=raw_path,
        mart=mart,
        store=store,
        watermark=checkpoint.incremental_watermark or end,
        warnings=tuple(dict.fromkeys(warnings)),
        candidate_paths=candidates,
    )
