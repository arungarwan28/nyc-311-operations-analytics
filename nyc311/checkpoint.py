"""Atomic checkpoint and bounded run-history persistence."""

from __future__ import annotations

import json
import os
import re
import secrets
import tempfile
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Mapping

from .errors import CheckpointError
from .periods import NYC_TZ, month_key, month_start

CHECKPOINT_VERSION = 1
RUN_HISTORY_LIMIT = 100
BACKFILL_STATUSES = frozenset({"not_started", "in_progress", "complete"})
SNAPSHOT_STATUSES = frozenset({"not_started", "in_progress", "complete"})
RUN_STATUSES = frozenset({"running", "succeeded", "failed"})
RUN_ID_PATTERN = re.compile(r"^\d{8}T\d{6}Z-[0-9a-f]{8}$")


def _now() -> datetime:
    return datetime.now(timezone.utc)


def new_run_id(
    *,
    now: datetime | None = None,
    existing: Iterable[str] = (),
) -> str:
    """Return a UTC timestamp plus a random suffix unused by ``existing``.

    The result always matches ``RUN_ID_PATTERN`` and is safe as a single path
    segment on POSIX and Windows.
    """

    timestamp = _aware(now or _now(), "now").astimezone(timezone.utc)
    token = timestamp.strftime("%Y%m%dT%H%M%SZ")
    taken = set(existing)
    for _ in range(100):
        candidate = f"{token}-{secrets.token_hex(4)}"
        if candidate not in taken:
            return candidate
    raise CheckpointError("could not generate a unique run id")


def _aware(value: datetime, field_name: str) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None:
        raise CheckpointError(f"{field_name} must be a timezone-aware datetime")
    return value.astimezone(timezone.utc)


def _iso_or_none(value: datetime | None) -> str | None:
    return value.isoformat() if value is not None else None


def _parse_aware(value: Any, field_name: str) -> datetime:
    if not isinstance(value, str):
        raise CheckpointError(f"{field_name} must be an ISO-8601 string")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise CheckpointError(f"{field_name} is not a valid timestamp") from exc
    return _aware(parsed, field_name)


def _parse_optional_aware(value: Any, field_name: str) -> datetime | None:
    if value is None:
        return None
    return _parse_aware(value, field_name)


def _parse_date(value: Any, field_name: str) -> date:
    if isinstance(value, datetime) or not isinstance(value, date):
        raise CheckpointError(f"{field_name} must be an ISO date")
    return value


def _parse_month_key(value: Any) -> str:
    if not isinstance(value, str):
        raise CheckpointError("completed_months entries must be strings")
    try:
        month = date.fromisoformat(f"{value}-01")
    except ValueError as exc:
        raise CheckpointError(
            f"Invalid completed month {value!r}; expected YYYY-MM"
        ) from exc
    if month_key(month) != value:
        raise CheckpointError(f"Invalid completed month {value!r}; expected YYYY-MM")
    return value


def _string_list(value: Any, field_name: str) -> list[str]:
    if not isinstance(value, list) or any(
        not isinstance(item, str) for item in value
    ):
        raise CheckpointError(f"{field_name} must be a list of strings")
    return list(value)


def _read_json(path: Path) -> Any | None:
    if not path.exists():
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise CheckpointError(f"Could not read {path}: {exc}") from exc


def _write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temp_name = tempfile.mkstemp(
        prefix=f".{path.name}.",
        suffix=".tmp",
        dir=path.parent,
    )
    temp_path = Path(temp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, indent=2)
            handle.write("\n")
        os.replace(temp_path, path)
    finally:
        temp_path.unlink(missing_ok=True)


@dataclass
class Checkpoint:
    """Durable state for one dataset and 24-month detail anchor."""

    dataset_id: str
    schema_hash: str
    detail_start: date
    backfill_status: str = "not_started"
    backfill_started_at: datetime | None = None
    completed_months: list[str] = field(default_factory=list)
    snapshot_status: str = "not_started"
    catchup_start: datetime | None = None
    catchup_end: datetime | None = None
    incremental_watermark: datetime | None = None
    last_successful_run_id: str | None = None
    created_at: datetime = field(default_factory=_now)
    updated_at: datetime = field(default_factory=_now)

    def __post_init__(self) -> None:
        self.validate()

    @classmethod
    def new(
        cls,
        dataset_id: str,
        schema_hash: str,
        detail_start: date,
        *,
        created_at: datetime | None = None,
        backfill_started_at: datetime | None = None,
    ) -> "Checkpoint":
        timestamp = _aware(created_at or _now(), "created_at")
        return cls(
            dataset_id=dataset_id,
            schema_hash=schema_hash,
            detail_start=detail_start,
            backfill_started_at=backfill_started_at,
            created_at=timestamp,
            updated_at=timestamp,
        )

    def validate(self) -> None:
        if not isinstance(self.dataset_id, str) or not self.dataset_id:
            raise CheckpointError("dataset_id must be a non-empty string")
        if not isinstance(self.schema_hash, str) or not self.schema_hash:
            raise CheckpointError("schema_hash must be a non-empty string")
        detail_start = _parse_date(self.detail_start, "detail_start")
        if detail_start != month_start(detail_start):
            raise CheckpointError("detail_start must be the first day of a month")
        if self.backfill_status not in BACKFILL_STATUSES:
            raise CheckpointError(f"Invalid backfill_status {self.backfill_status!r}")
        if self.snapshot_status not in SNAPSHOT_STATUSES:
            raise CheckpointError(f"Invalid snapshot_status {self.snapshot_status!r}")
        if not isinstance(self.completed_months, list):
            raise CheckpointError("completed_months must be a list")
        months = [_parse_month_key(value) for value in self.completed_months]
        if len(months) != len(set(months)):
            raise CheckpointError("completed_months contains duplicates")
        if any(month < month_key(detail_start) for month in months):
            raise CheckpointError("month must not be before detail_start")
        created_at = _aware(self.created_at, "created_at")
        updated_at = _aware(self.updated_at, "updated_at")
        if updated_at < created_at:
            raise CheckpointError("updated_at must not be before created_at")
        if self.backfill_started_at is not None:
            started_at = _aware(
                self.backfill_started_at, "backfill_started_at"
            )
            if started_at > updated_at:
                raise CheckpointError(
                    "backfill_started_at must not be after updated_at"
                )
        update_month = month_key(updated_at.astimezone(NYC_TZ).date())
        if any(month > update_month for month in months):
            raise CheckpointError("month must not be after the checkpoint update")
        if (self.catchup_start is None) != (self.catchup_end is None):
            raise CheckpointError("catchup_start and catchup_end must both be set")
        if self.catchup_start is not None:
            start = _aware(self.catchup_start, "catchup_start")
            end = _aware(self.catchup_end, "catchup_end")
            if start > end:
                raise CheckpointError("catchup_start must not be after catchup_end")
        if self.incremental_watermark is not None:
            _aware(self.incremental_watermark, "incremental_watermark")
        if self.last_successful_run_id is not None and not isinstance(
            self.last_successful_run_id, str
        ):
            raise CheckpointError("last_successful_run_id must be a string or null")
        if self.backfill_status == "complete":
            if self.snapshot_status != "complete":
                raise CheckpointError(
                    "complete backfill requires a complete snapshot"
                )
            if self.catchup_start is None or self.catchup_end is None:
                raise CheckpointError(
                    "complete backfill requires catchup_start and catchup_end"
                )
            if self.incremental_watermark is None:
                raise CheckpointError(
                    "complete backfill requires an incremental watermark"
                )
            if _aware(
                self.incremental_watermark, "incremental_watermark"
            ) < _aware(self.catchup_end, "catchup_end"):
                raise CheckpointError(
                    "incremental watermark must not be before catchup_end"
                )

    def to_dict(self) -> dict[str, Any]:
        self.validate()
        return {
            "version": CHECKPOINT_VERSION,
            "dataset_id": self.dataset_id,
            "schema_hash": self.schema_hash,
            "detail_start": self.detail_start.isoformat(),
            "backfill_status": self.backfill_status,
            "backfill_started_at": _iso_or_none(self.backfill_started_at),
            "completed_months": sorted(self.completed_months),
            "snapshot_status": self.snapshot_status,
            "catchup_start": _iso_or_none(self.catchup_start),
            "catchup_end": _iso_or_none(self.catchup_end),
            "incremental_watermark": _iso_or_none(self.incremental_watermark),
            "last_successful_run_id": self.last_successful_run_id,
            "created_at": self.created_at.isoformat(),
            "updated_at": self.updated_at.isoformat(),
        }

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> "Checkpoint":
        if not isinstance(payload, Mapping):
            raise CheckpointError("Checkpoint payload must be a JSON object")
        if payload.get("version") != CHECKPOINT_VERSION:
            raise CheckpointError(
                f"Unsupported checkpoint version {payload.get('version')!r}"
            )
        required = (
            "dataset_id",
            "schema_hash",
            "detail_start",
            "backfill_status",
            "completed_months",
            "snapshot_status",
            "created_at",
            "updated_at",
        )
        missing = [key for key in required if key not in payload]
        if missing:
            raise CheckpointError(
                "Checkpoint is missing required fields: " + ", ".join(missing)
            )
        try:
            return cls(
                dataset_id=payload["dataset_id"],
                schema_hash=payload["schema_hash"],
                detail_start=date.fromisoformat(payload["detail_start"]),
                backfill_status=payload["backfill_status"],
                backfill_started_at=_parse_optional_aware(
                    payload.get("backfill_started_at"), "backfill_started_at"
                ),
                completed_months=_string_list(
                    payload["completed_months"], "completed_months"
                ),
                snapshot_status=payload["snapshot_status"],
                catchup_start=_parse_optional_aware(
                    payload.get("catchup_start"), "catchup_start"
                ),
                catchup_end=_parse_optional_aware(
                    payload.get("catchup_end"), "catchup_end"
                ),
                incremental_watermark=_parse_optional_aware(
                    payload.get("incremental_watermark"),
                    "incremental_watermark",
                ),
                last_successful_run_id=payload.get("last_successful_run_id"),
                created_at=_parse_aware(payload["created_at"], "created_at"),
                updated_at=_parse_aware(payload["updated_at"], "updated_at"),
            )
        except (TypeError, ValueError) as exc:
            raise CheckpointError(f"Invalid checkpoint payload: {exc}") from exc

    @classmethod
    def load(cls, path: Path) -> "Checkpoint | None":
        payload = _read_json(path)
        if payload is None:
            return None
        return cls.from_dict(payload)

    def save(self, path: Path, *, updated_at: datetime | None = None) -> None:
        if updated_at is not None:
            self.updated_at = _aware(updated_at, "updated_at")
        self.validate()
        _write_json(path, self.to_dict())

    def require_compatible(
        self,
        *,
        dataset_id: str,
        schema_hash: str,
        detail_start: date,
    ) -> None:
        mismatches = []
        if self.dataset_id != dataset_id:
            mismatches.append(f"dataset_id={self.dataset_id!r}")
        if self.schema_hash != schema_hash:
            mismatches.append(f"schema_hash={self.schema_hash!r}")
        if self.detail_start != detail_start:
            mismatches.append(f"detail_start={self.detail_start.isoformat()}")
        if mismatches:
            raise CheckpointError(
                "Checkpoint does not match the current run: " + ", ".join(mismatches)
            )

    def _touch(self, updated_at: datetime | None) -> None:
        self.updated_at = _aware(updated_at or _now(), "updated_at")

    def mark_month_complete(
        self, month: date, *, updated_at: datetime | None = None
    ) -> None:
        normalized = _parse_date(month, "month")
        if normalized != month_start(normalized):
            raise CheckpointError("month must be the first day of a month")
        key = month_key(normalized)
        if key < month_key(self.detail_start):
            raise CheckpointError("month must not be before detail_start")
        operation_at = _aware(updated_at or _now(), "updated_at")
        operation_month = month_key(operation_at.astimezone(NYC_TZ).date())
        if key > operation_month:
            raise CheckpointError("month must not be after the checkpoint update")
        if key not in self.completed_months:
            self.completed_months = sorted([*self.completed_months, key])
        if self.backfill_status == "not_started":
            self.backfill_status = "in_progress"
        self._touch(operation_at)
        self.validate()

    def mark_backfill_complete(self, *, updated_at: datetime | None = None) -> None:
        if not self.completed_months:
            raise CheckpointError(
                "cannot complete a backfill without completed months"
            )
        if self.snapshot_status != "complete":
            raise CheckpointError(
                "complete backfill requires a complete snapshot"
            )
        if self.catchup_start is None or self.catchup_end is None:
            raise CheckpointError(
                "complete backfill requires catchup_start and catchup_end"
            )
        if self.incremental_watermark is None:
            raise CheckpointError(
                "complete backfill requires an incremental watermark"
            )
        if _aware(
            self.incremental_watermark, "incremental_watermark"
        ) != _aware(self.catchup_end, "catchup_end"):
            raise CheckpointError(
                "incremental watermark must equal catchup_end"
            )
        self.backfill_status = "complete"
        self._touch(updated_at)
        self.validate()

    def mark_snapshot_complete(self, *, updated_at: datetime | None = None) -> None:
        self.snapshot_status = "complete"
        self._touch(updated_at)
        self.validate()

    def mark_catchup(
        self,
        start: datetime,
        end: datetime,
        *,
        updated_at: datetime | None = None,
    ) -> None:
        self.catchup_start = _aware(start, "catchup_start")
        self.catchup_end = _aware(end, "catchup_end")
        self._touch(updated_at)
        self.validate()

    def mark_incremental(
        self,
        watermark: datetime,
        run_id: str,
        *,
        updated_at: datetime | None = None,
    ) -> None:
        if not isinstance(run_id, str) or not run_id:
            raise CheckpointError("run_id must be a non-empty string")
        new_watermark = _aware(watermark, "incremental_watermark")
        if self.incremental_watermark is not None and new_watermark < _aware(
            self.incremental_watermark, "incremental_watermark"
        ):
            raise CheckpointError(
                "incremental watermark must not move backward"
            )
        self.incremental_watermark = new_watermark
        self.last_successful_run_id = run_id
        self._touch(updated_at)
        self.validate()


@dataclass
class RunRecord:
    """One bounded run-history entry."""

    run_id: str
    command: str
    status: str
    started_at: datetime
    finished_at: datetime | None = None
    source_updated_at: datetime | None = None
    window_start: datetime | None = None
    window_end: datetime | None = None
    catchup_start: datetime | None = None
    catchup_end: datetime | None = None
    counts: dict[str, int] = field(default_factory=dict)
    warnings: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)
    outputs: list[str] = field(default_factory=list)

    def __post_init__(self) -> None:
        self.validate()

    def validate(self) -> None:
        if not isinstance(self.run_id, str) or not self.run_id:
            raise CheckpointError("run_id must be a non-empty string")
        if not isinstance(self.command, str) or not self.command:
            raise CheckpointError("command must be a non-empty string")
        if self.status not in RUN_STATUSES:
            raise CheckpointError(f"Invalid run status {self.status!r}")
        _aware(self.started_at, "started_at")
        if self.finished_at is not None:
            finished = _aware(self.finished_at, "finished_at")
            if finished < self.started_at.astimezone(timezone.utc):
                raise CheckpointError("finished_at must not be before started_at")
        if self.status == "running" and self.finished_at is not None:
            raise CheckpointError("A running record must not have finished_at")
        if self.status != "running" and self.finished_at is None:
            raise CheckpointError("A completed record must have finished_at")
        if self.source_updated_at is not None:
            _aware(self.source_updated_at, "source_updated_at")
        if (self.window_start is None) != (self.window_end is None):
            raise CheckpointError("window_start and window_end must both be set")
        if self.window_start is not None:
            start = _aware(self.window_start, "window_start")
            end = _aware(self.window_end, "window_end")
            if start > end:
                raise CheckpointError("window_start must not be after window_end")
        if (self.catchup_start is None) != (self.catchup_end is None):
            raise CheckpointError(
                "catchup_start and catchup_end must both be set"
            )
        if self.catchup_start is not None:
            start = _aware(self.catchup_start, "catchup_start")
            end = _aware(self.catchup_end, "catchup_end")
            if start > end:
                raise CheckpointError(
                    "catchup_start must not be after catchup_end"
                )
        if not isinstance(self.counts, dict) or any(
            not isinstance(key, str)
            or not isinstance(value, int)
            or isinstance(value, bool)
            or value < 0
            for key, value in self.counts.items()
        ):
            raise CheckpointError("counts must be non-negative integers")
        for field_name, values in (
            ("warnings", self.warnings),
            ("errors", self.errors),
            ("outputs", self.outputs),
        ):
            if not isinstance(values, list) or any(
                not isinstance(value, str) for value in values
            ):
                raise CheckpointError(f"{field_name} must be a list of strings")

    def to_dict(self) -> dict[str, Any]:
        self.validate()
        return {
            "run_id": self.run_id,
            "command": self.command,
            "status": self.status,
            "started_at": self.started_at.isoformat(),
            "finished_at": _iso_or_none(self.finished_at),
            "source_updated_at": _iso_or_none(self.source_updated_at),
            "window_start": _iso_or_none(self.window_start),
            "window_end": _iso_or_none(self.window_end),
            "catchup_start": _iso_or_none(self.catchup_start),
            "catchup_end": _iso_or_none(self.catchup_end),
            "counts": dict(sorted(self.counts.items())),
            "warnings": list(self.warnings),
            "errors": list(self.errors),
            "outputs": list(self.outputs),
        }

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> "RunRecord":
        if not isinstance(payload, Mapping):
            raise CheckpointError("Run record must be a JSON object")
        required = ("run_id", "command", "status", "started_at")
        missing = [key for key in required if key not in payload]
        if missing:
            raise CheckpointError(
                "Run record is missing required fields: " + ", ".join(missing)
            )
        counts = payload.get("counts")
        warnings = payload.get("warnings")
        errors = payload.get("errors")
        outputs = payload.get("outputs")
        try:
            return cls(
                run_id=payload["run_id"],
                command=payload["command"],
                status=payload["status"],
                started_at=_parse_aware(payload["started_at"], "started_at"),
                finished_at=_parse_optional_aware(
                    payload.get("finished_at"), "finished_at"
                ),
                source_updated_at=_parse_optional_aware(
                    payload.get("source_updated_at"), "source_updated_at"
                ),
                window_start=_parse_optional_aware(
                    payload.get("window_start"), "window_start"
                ),
                window_end=_parse_optional_aware(
                    payload.get("window_end"), "window_end"
                ),
                catchup_start=_parse_optional_aware(
                    payload.get("catchup_start"), "catchup_start"
                ),
                catchup_end=_parse_optional_aware(
                    payload.get("catchup_end"), "catchup_end"
                ),
                counts={} if counts is None else counts,
                warnings=(
                    [] if warnings is None else _string_list(warnings, "warnings")
                ),
                errors=[] if errors is None else _string_list(errors, "errors"),
                outputs=[] if outputs is None else _string_list(outputs, "outputs"),
            )
        except (TypeError, ValueError) as exc:
            raise CheckpointError(f"Invalid run record: {exc}") from exc


@dataclass
class RunHistory:
    """Bounded append-only run history, newest entries last."""

    records: list[RunRecord] = field(default_factory=list)

    @classmethod
    def load(cls, path: Path) -> "RunHistory":
        payload = _read_json(path)
        if payload is None:
            return cls()
        if not isinstance(payload, list):
            raise CheckpointError("Run history must be a JSON array")
        records = [RunRecord.from_dict(item) for item in payload]
        history = cls(records=records[-RUN_HISTORY_LIMIT:])
        history.validate()
        return history

    def save(self, path: Path) -> None:
        self.validate()
        _write_json(path, [record.to_dict() for record in self.records])

    def append(self, record: RunRecord) -> None:
        if any(existing.run_id == record.run_id for existing in self.records):
            raise CheckpointError(f"Duplicate run_id {record.run_id!r}")
        self.records.append(record)
        if len(self.records) > RUN_HISTORY_LIMIT:
            del self.records[:-RUN_HISTORY_LIMIT]
        self.validate()

    def validate(self) -> None:
        if len(self.records) > RUN_HISTORY_LIMIT:
            raise CheckpointError(
                f"Run history is limited to {RUN_HISTORY_LIMIT} records"
            )
        seen: set[str] = set()
        for record in self.records:
            record.validate()
            if record.run_id in seen:
                raise CheckpointError(f"Duplicate run_id {record.run_id!r}")
            seen.add(record.run_id)


def recover_pending_run(
    history: RunHistory,
    history_path: Path,
    pending_path: Path,
) -> None:
    """Merge a successfully finished run that failed to reach history."""

    if not pending_path.exists():
        return
    try:
        payload = json.loads(pending_path.read_text(encoding="utf-8"))
        record = RunRecord.from_dict(payload)
        if record.status != "succeeded":
            raise CheckpointError("pending run is not successful")
    except (OSError, json.JSONDecodeError, CheckpointError) as exc:
        raise CheckpointError(f"Could not recover pending run: {exc}") from exc

    for index, existing in enumerate(history.records):
        if existing.run_id == record.run_id:
            history.records[index] = record
            break
    else:
        history.append(record)
    history.save(history_path)
    pending_path.unlink(missing_ok=True)


def write_pending_run(pending_path: Path, record: RunRecord) -> None:
    """Persist a successful record before the bounded history save."""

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


def save_history_with_pending(
    history: RunHistory,
    history_path: Path,
    pending_path: Path,
    record: RunRecord,
) -> None:
    """Save history with a recoverable pending marker for a finished run."""

    write_pending_run(pending_path, record)
    try:
        history.save(history_path)
    except Exception:
        history.save(history_path)
    pending_path.unlink(missing_ok=True)
