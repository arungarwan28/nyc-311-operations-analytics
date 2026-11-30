"""Minimal Socrata SODA client for the NYC 311 incremental contract."""

from __future__ import annotations

import logging
import random
import time
from datetime import datetime, timezone
from typing import Any, Callable, Iterator, Sequence

import requests

from .config import Settings
from .errors import SocrataError

logger = logging.getLogger(__name__)

RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}


def _soql_utc(value: datetime) -> str:
    if value.tzinfo is None:
        raise ValueError("Socrata timestamps must be timezone-aware")
    # Preserve milliseconds: source :updated_at values frequently share a
    # second, and truncating them can make a bounded window empty or skip rows.
    return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3]


def _escape_soql_text(value: Any) -> str:
    return str(value).replace("'", "''")


class SocrataClient:
    """Small client with retries, metadata access, and keyset pagination.

    The client intentionally exposes only the calls Phase 1 needs. Ingestion
    logic remains in ``ingest.py`` so the transport is easy to test.
    """

    def __init__(
        self,
        settings: Settings,
        session: requests.Session | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.settings = settings
        self.session = session or requests.Session()
        self._sleep = sleep
        self.session.headers.setdefault("Accept", "application/json")
        self.session.headers.setdefault("User-Agent", "nyc311-analytics/0.1")
        if settings.app_token:
            self.session.headers["X-App-Token"] = settings.app_token

    def _wait(self, attempt: int, retry_after: str | None) -> None:
        if retry_after:
            try:
                delay = max(0.0, float(retry_after))
            except ValueError:
                delay = min(2 ** (attempt - 1), 16)
        else:
            delay = min(2 ** (attempt - 1), 16)
        delay += random.uniform(0, 0.5)
        self._sleep(delay)

    def _get_json(
        self, url: str, params: dict[str, Any] | None = None
    ) -> Any:
        last_error: Exception | None = None

        for attempt in range(1, self.settings.max_retries + 1):
            try:
                response = self.session.get(
                    url,
                    params=params,
                    timeout=self.settings.timeout_seconds,
                )
            except requests.RequestException as exc:
                last_error = exc
                if attempt >= self.settings.max_retries:
                    break
                logger.warning(
                    "Socrata request failed (attempt %s/%s): %s",
                    attempt,
                    self.settings.max_retries,
                    exc,
                )
                self._wait(attempt, None)
                continue

            if response.status_code in RETRYABLE_STATUS_CODES:
                if attempt >= self.settings.max_retries:
                    raise SocrataError(
                        f"Socrata returned HTTP {response.status_code} after "
                        f"{attempt} attempts: {response.text[:300]}"
                    )
                logger.warning(
                    "Socrata returned HTTP %s (attempt %s/%s); retrying",
                    response.status_code,
                    attempt,
                    self.settings.max_retries,
                )
                self._wait(attempt, response.headers.get("Retry-After"))
                continue

            if response.status_code >= 400:
                raise SocrataError(
                    f"Socrata returned HTTP {response.status_code}: "
                    f"{response.text[:500]}"
                )

            try:
                return response.json()
            except ValueError as exc:
                last_error = exc
                if attempt >= self.settings.max_retries:
                    break
                logger.warning(
                    "Socrata returned invalid JSON (attempt %s/%s); retrying",
                    attempt,
                    self.settings.max_retries,
                )
                self._wait(attempt, None)

        raise SocrataError(
            f"Socrata request failed after {self.settings.max_retries} attempts: "
            f"{last_error}"
        )

    def metadata(self) -> dict[str, Any]:
        metadata = self._get_json(self.settings.metadata_url)
        if not isinstance(metadata, dict):
            raise SocrataError("Dataset metadata response was not a JSON object")
        return metadata

    def source_updated_at(self, metadata: dict[str, Any]) -> datetime:
        rows_updated_at = metadata.get("rowsUpdatedAt")
        if rows_updated_at is None:
            raise SocrataError("Dataset metadata does not include rowsUpdatedAt")
        try:
            return datetime.fromtimestamp(int(rows_updated_at), tz=timezone.utc)
        except (TypeError, ValueError, OSError) as exc:
            raise SocrataError(
                f"Invalid rowsUpdatedAt value: {rows_updated_at!r}"
            ) from exc

    def recent_sample(
        self,
        fields: Sequence[str] = (":id", ":updated_at", "unique_key"),
    ) -> dict[str, Any] | None:
        rows = self._get_json(
            self.settings.resource_url,
            params={
                "$select": ",".join(fields),
                "$order": ":updated_at DESC",
                "$limit": 1,
            },
        )
        if not isinstance(rows, list):
            raise SocrataError("Recent-sample response was not a JSON array")
        return rows[0] if rows else None

    def count_updated_window(self, start: datetime, end: datetime) -> int:
        where = (
            f":updated_at > '{_soql_utc(start)}' "
            f"AND :updated_at <= '{_soql_utc(end)}'"
        )
        rows = self._get_json(
            self.settings.resource_url,
            params={"$select": "count(*)", "$where": where},
        )
        if not isinstance(rows, list) or not rows or not isinstance(rows[0], dict):
            raise SocrataError(f"Unexpected count response: {rows!r}")
        value = next(iter(rows[0].values()), None)
        try:
            return int(float(value))
        except (TypeError, ValueError) as exc:
            raise SocrataError(f"Unexpected count value: {rows[0]!r}") from exc

    def iter_updated_window(
        self,
        start: datetime,
        end: datetime,
        select_fields: Sequence[str],
        page_size: int = 5_000,
        max_rows: int | None = None,
    ) -> Iterator[list[dict[str, Any]]]:
        """Yield pages of rows whose hidden ``:updated_at`` falls in the window.

        The upper bound is fixed by the caller. Pagination uses ``:id`` keyset
        ordering rather than offsets, which stays stable when many rows share
        the same update timestamp. Socrata's visible ``:id`` strings are not
        guaranteed to be lexicographically monotonic across pages; completeness
        is verified by comparing the fetched row count with the source count in
        the caller, not by string sorting.
        """

        if ":id" not in select_fields:
            raise ValueError("select_fields must include ':id' for keyset pagination")
        if start.tzinfo is None or end.tzinfo is None:
            raise ValueError("start and end must be timezone-aware")
        if start >= end:
            raise ValueError("start must be earlier than end")
        if not 1 <= page_size <= 50_000:
            raise ValueError("page_size must be between 1 and 50000")
        base_where = (
            f":updated_at > '{_soql_utc(start)}' "
            f"AND :updated_at <= '{_soql_utc(end)}'"
        )
        last_id: str | None = None
        fetched = 0

        while True:
            where = base_where
            if last_id is not None:
                where += f" AND :id > '{_escape_soql_text(last_id)}'"

            rows = self._get_json(
                self.settings.resource_url,
                params={
                    "$select": ",".join(select_fields),
                    "$where": where,
                    "$order": ":id",
                    "$limit": page_size,
                },
            )
            if not isinstance(rows, list):
                raise SocrataError("Resource response was not a JSON array")
            if not rows:
                break

            if max_rows is not None:
                remaining = max_rows - fetched
                if remaining <= 0:
                    break
                if len(rows) > remaining:
                    rows = rows[:remaining]

            yield rows
            fetched += len(rows)

            next_id = rows[-1].get(":id")
            if next_id is None or next_id == "":
                raise SocrataError("Socrata page is missing the :id system field")
            if next_id == last_id:
                raise SocrataError("Socrata keyset pagination did not advance")
            last_id = str(next_id)

            if len(rows) < page_size:
                break
            if max_rows is not None and fetched >= max_rows:
                break
