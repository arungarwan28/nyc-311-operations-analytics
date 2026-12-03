"""Minimal Socrata SODA client for the NYC 311 incremental contract."""

from __future__ import annotations

import csv
import io
import logging
import random
import time
from datetime import datetime, timezone
from typing import Any, Callable, Iterator, Sequence

import requests

from .config import MAX_SOCRATA_PAGE_SIZE, Settings
from .errors import SocrataError

logger = logging.getLogger(__name__)

RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}


def _soql_utc(value: datetime) -> str:
    if value.tzinfo is None:
        raise ValueError("Socrata timestamps must be timezone-aware")
    # Preserve milliseconds: source :updated_at values frequently share a
    # second, and truncating them can make a bounded window empty or skip rows.
    return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3]


def _soql_local(value: datetime) -> str:
    """Format a naive NYC wall-clock timestamp for floating source fields.

    ``created_date`` and ``closed_date`` are floating timestamps: they carry no
    zone, so the query must compare the wall-clock text exactly as stored.
    Converting an aware datetime here would silently shift the window.
    """

    if value.tzinfo is not None:
        raise ValueError(
            "floating source timestamps must be naive NYC wall-clock"
        )
    # Keep milliseconds: backfill upper bounds come from a run timestamp, and
    # truncating to whole seconds would silently shrink the month window.
    return value.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3]


def _escape_soql_text(value: Any) -> str:
    return str(value).replace("'", "''")


def _created_where(start: datetime, end: datetime, open_only: bool) -> str:
    if start.tzinfo is not None or end.tzinfo is not None:
        raise ValueError(
            "created_date bounds must be naive NYC wall-clock datetimes"
        )
    if start >= end:
        raise ValueError("start must be earlier than end")
    where = (
        f"created_date >= '{_soql_local(start)}' "
        f"AND created_date < '{_soql_local(end)}'"
    )
    if open_only:
        where += " AND closed_date IS NULL"
    return where


class SocrataClient:
    """Small client with retries, metadata access, and keyset pagination.

    The client intentionally exposes only the transport calls the local
    pipeline needs. Ingestion logic remains in ``ingest.py`` so the transport
    is easy to test.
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

    def _load(
        self,
        url: str,
        params: dict[str, Any] | None,
        *,
        parse: Callable[[requests.Response], Any],
        timeout: int | None = None,
        headers: dict[str, str] | None = None,
    ) -> Any:
        """Fetch and parse one response, bounded by ``max_retries`` attempts."""

        last_error: Exception | None = None
        request_timeout = (
            self.settings.timeout_seconds if timeout is None else timeout
        )

        for attempt in range(1, self.settings.max_retries + 1):
            try:
                response = self.session.get(
                    url,
                    params=params,
                    timeout=request_timeout,
                    headers=headers,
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
                return parse(response)
            except ValueError as exc:
                last_error = exc
                if attempt >= self.settings.max_retries:
                    break
                logger.warning(
                    "Socrata returned an unparseable response "
                    "(attempt %s/%s): %s",
                    attempt,
                    self.settings.max_retries,
                    exc,
                )
                self._wait(attempt, None)

        raise SocrataError(
            f"Socrata request failed after {self.settings.max_retries} attempts: "
            f"{last_error}"
        )

    def _get_json(
        self, url: str, params: dict[str, Any] | None = None
    ) -> Any:
        return self._load(url, params, parse=lambda response: response.json())

    def _get_csv(
        self, url: str, params: dict[str, Any]
    ) -> list[dict[str, Any]]:
        def parse(response: requests.Response) -> list[dict[str, Any]]:
            text = response.content.decode("utf-8-sig")
            try:
                return [
                    dict(row) for row in csv.DictReader(io.StringIO(text))
                ]
            except csv.Error as exc:
                raise ValueError(f"Invalid CSV response: {exc}") from exc

        return self._load(
            url,
            params,
            parse=parse,
            timeout=self.settings.backfill_timeout_seconds,
            headers={"Accept": "text/csv"},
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

    def latest_updated_at(self) -> datetime | None:
        """Return the newest row ``:updated_at`` currently in the dataset.

        ``rowsUpdatedAt`` is the publication's nominal timestamp and can
        precede the rows it publishes. Catch-up needs the actual newest row
        timestamp so it does not drop the tail of the latest publication.
        """

        rows = self._get_json(
            self.settings.resource_url,
            params={"$select": "max(:updated_at)"},
        )
        if not isinstance(rows, list):
            raise SocrataError(
                "Latest-updated-at response was not a JSON array"
            )
        if not rows:
            return None
        if not isinstance(rows[0], dict):
            raise SocrataError(
                f"Unexpected latest-updated-at response: {rows[0]!r}"
            )
        value = next(iter(rows[0].values()), None)
        if value is None:
            return None
        try:
            parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        except ValueError as exc:
            raise SocrataError(
                f"Invalid latest :updated_at value: {value!r}"
            ) from exc
        if parsed.tzinfo is None:
            raise SocrataError(
                f"Invalid latest :updated_at value: {value!r}"
            )
        return parsed.astimezone(timezone.utc)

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

    def _count(self, where: str) -> int:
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

    def count_updated_window(self, start: datetime, end: datetime) -> int:
        where = (
            f":updated_at > '{_soql_utc(start)}' "
            f"AND :updated_at <= '{_soql_utc(end)}'"
        )
        return self._count(where)

    def count_created_window(
        self,
        start: datetime,
        end: datetime,
        *,
        open_only: bool = False,
    ) -> int:
        """Count source rows whose floating ``created_date`` is in the window."""

        return self._count(_created_where(start, end, open_only))

    def count_open_before(self, cutoff: datetime) -> int:
        """Count requests created before ``cutoff`` that are still open."""

        if cutoff.tzinfo is not None:
            raise ValueError(
                "created_date cutoff must be naive NYC wall-clock"
            )
        where = (
            f"created_date < '{_soql_local(cutoff)}' "
            "AND closed_date IS NULL"
        )
        return self._count(where)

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

    def _iter_window(
        self,
        where: str,
        select_fields: Sequence[str],
        *,
        page_size: int,
        max_rows: int | None,
    ) -> Iterator[list[dict[str, Any]]]:
        last_id: str | None = None
        fetched = 0

        while True:
            page_where = where
            if last_id is not None:
                page_where += f" AND :id > '{_escape_soql_text(last_id)}'"

            rows = self._get_csv(
                self.settings.resource_csv_url,
                params={
                    "$select": ",".join(select_fields),
                    "$where": page_where,
                    "$order": ":id",
                    "$limit": page_size,
                },
            )
            if not rows:
                break

            if max_rows is not None:
                remaining = max_rows - fetched
                if remaining <= 0:
                    break
                if len(rows) > remaining:
                    rows = rows[:remaining]

            for row in rows:
                row_id = row.get(":id")
                if row_id is None or str(row_id) == "":
                    raise SocrataError(
                        "Socrata CSV page is missing the :id system field"
                    )

            yield rows
            fetched += len(rows)

            next_id = str(rows[-1][":id"])
            if next_id == last_id:
                raise SocrataError("Socrata keyset pagination did not advance")
            last_id = next_id

            if len(rows) < page_size:
                break
            if max_rows is not None and fetched >= max_rows:
                break

    def iter_created_window(
        self,
        start: datetime,
        end: datetime,
        select_fields: Sequence[str],
        *,
        page_size: int = MAX_SOCRATA_PAGE_SIZE,
        max_rows: int | None = None,
        open_only: bool = False,
    ) -> Iterator[list[dict[str, Any]]]:
        """Yield CSV pages of rows whose floating ``created_date`` is in range.

        Pages use ``:id`` keyset ordering with 50,000 rows by default and the
        longer backfill timeout, because a valid 50k CSV page can exceed the
        normal JSON timeout.
        """

        if ":id" not in select_fields:
            raise ValueError(
                "select_fields must include ':id' for keyset pagination"
            )
        if not 1 <= page_size <= MAX_SOCRATA_PAGE_SIZE:
            raise ValueError(
                f"page_size must be between 1 and {MAX_SOCRATA_PAGE_SIZE}"
            )
        return self._iter_window(
            _created_where(start, end, open_only),
            select_fields,
            page_size=page_size,
            max_rows=max_rows,
        )
