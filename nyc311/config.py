"""Runtime configuration for local ingestion runs."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

DEFAULT_DATASET_ID = "erm2-nwe9"
DEFAULT_API_BASE = "https://data.cityofnewyork.us"
DEFAULT_DATA_DIR = Path("data")
DEFAULT_RAW_DIR = Path("data/raw")
DEFAULT_TIMEOUT_SECONDS = 60
DEFAULT_BACKFILL_TIMEOUT_SECONDS = 240
DEFAULT_MAX_RETRIES = 5
DEFAULT_PAGE_SIZE = 50_000
DEFAULT_OVERLAP_MINUTES = 15
DEFAULT_CATCHUP_MEMORY_LIMIT_MB = 1024
DEFAULT_RAW_RETENTION_DAYS = 60

MAX_SOCRATA_PAGE_SIZE = 50_000


@dataclass(frozen=True)
class Settings:
    """Configuration resolved from environment variables."""

    dataset_id: str = DEFAULT_DATASET_ID
    api_base: str = DEFAULT_API_BASE
    app_token: str | None = None
    data_dir: Path = DEFAULT_DATA_DIR
    raw_dir: Path = DEFAULT_RAW_DIR
    timeout_seconds: int = DEFAULT_TIMEOUT_SECONDS
    backfill_timeout_seconds: int = DEFAULT_BACKFILL_TIMEOUT_SECONDS
    max_retries: int = DEFAULT_MAX_RETRIES
    page_size: int = DEFAULT_PAGE_SIZE
    overlap_minutes: int = DEFAULT_OVERLAP_MINUTES
    catchup_memory_limit_mb: int = DEFAULT_CATCHUP_MEMORY_LIMIT_MB
    raw_retention_days: int = DEFAULT_RAW_RETENTION_DAYS

    def __post_init__(self) -> None:
        if not 1 <= self.page_size <= MAX_SOCRATA_PAGE_SIZE:
            raise ValueError(
                f"page_size must be between 1 and {MAX_SOCRATA_PAGE_SIZE}"
            )
        if self.timeout_seconds < 1:
            raise ValueError("timeout_seconds must be positive")
        if self.backfill_timeout_seconds < 1:
            raise ValueError("backfill_timeout_seconds must be positive")
        if self.max_retries < 1:
            raise ValueError("max_retries must be at least 1")
        if self.overlap_minutes < 0:
            raise ValueError("overlap_minutes must not be negative")
        if self.catchup_memory_limit_mb < 1:
            raise ValueError("catchup_memory_limit_mb must be positive")
        if self.raw_retention_days < 0:
            raise ValueError("raw_retention_days must not be negative")

    @property
    def metadata_url(self) -> str:
        return f"{self.api_base.rstrip('/')}/api/views/{self.dataset_id}.json"

    @property
    def resource_url(self) -> str:
        return f"{self.api_base.rstrip('/')}/resource/{self.dataset_id}.json"

    @property
    def resource_csv_url(self) -> str:
        return f"{self.api_base.rstrip('/')}/resource/{self.dataset_id}.csv"

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            dataset_id=os.getenv("NYC311_DATASET_ID", DEFAULT_DATASET_ID),
            api_base=os.getenv("NYC311_API_BASE", DEFAULT_API_BASE),
            app_token=os.getenv("SOCRATA_APP_TOKEN") or None,
            data_dir=Path(os.getenv("NYC311_DATA_DIR", str(DEFAULT_DATA_DIR))),
            raw_dir=Path(os.getenv("NYC311_RAW_DIR", str(DEFAULT_RAW_DIR))),
            timeout_seconds=int(
                os.getenv("NYC311_TIMEOUT", str(DEFAULT_TIMEOUT_SECONDS))
            ),
            backfill_timeout_seconds=int(
                os.getenv(
                    "NYC311_BACKFILL_TIMEOUT",
                    str(DEFAULT_BACKFILL_TIMEOUT_SECONDS),
                )
            ),
            max_retries=int(
                os.getenv("NYC311_MAX_RETRIES", str(DEFAULT_MAX_RETRIES))
            ),
            page_size=int(os.getenv("NYC311_PAGE_SIZE", str(DEFAULT_PAGE_SIZE))),
            overlap_minutes=int(
                os.getenv(
                    "NYC311_OVERLAP_MINUTES", str(DEFAULT_OVERLAP_MINUTES)
                )
            ),
            catchup_memory_limit_mb=int(
                os.getenv(
                    "NYC311_CATCHUP_MEMORY_LIMIT_MB",
                    str(DEFAULT_CATCHUP_MEMORY_LIMIT_MB),
                )
            ),
            raw_retention_days=int(
                os.getenv(
                    "NYC311_RAW_RETENTION_DAYS",
                    str(DEFAULT_RAW_RETENTION_DAYS),
                )
            ),
        )
