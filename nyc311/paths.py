"""Filesystem layout for the local analytical store."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from pathlib import Path

from .periods import month_key


@dataclass(frozen=True)
class DataPaths:
    """Filesystem layout for the local analytical store."""

    root: Path = Path("data")

    @property
    def requests_dir(self) -> Path:
        return self.root / "curated" / "requests"

    @property
    def open_snapshot(self) -> Path:
        return self.root / "curated" / "open_requests.parquet"

    @property
    def raw_increments(self) -> Path:
        return self.root / "raw" / "increments"

    @property
    def raw_backfill(self) -> Path:
        return self.root / "raw" / "backfill"

    @property
    def quarantine(self) -> Path:
        return self.root / "quarantine" / "missing_created_date.parquet"

    @property
    def mart_dir(self) -> Path:
        return self.root / "mart"

    @property
    def state_dir(self) -> Path:
        return self.root / "state"

    def request_partition(self, month: date) -> Path:
        return self.requests_dir / f"{month_key(month)}.parquet"
