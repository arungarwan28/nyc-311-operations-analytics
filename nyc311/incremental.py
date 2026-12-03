"""Fixed-window catch-up execution and future incremental ingestion primitives."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Sequence

import pandas as pd

from .checkpoint import Checkpoint
from .errors import IngestError, ValidationError
from .ingest import reconcile_ids, row_ids
from .paths import DataPaths
from .periods import month_key, month_start
from .socrata import SocrataClient
from .store import UpsertResult, apply_changes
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
        result = _result(
            start=start,
            end=end,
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
