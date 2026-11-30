"""Phase 1 ingestion: probe the contract, verify pagination, and fetch a sample."""

from __future__ import annotations

import json
import logging
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from .config import Settings
from .errors import IngestError, SchemaError, SocrataError, ValidationError
from .schema import (
    check_metadata,
    check_system_fields,
    load_manifest,
    metadata_columns,
)
from .socrata import SocrataClient
from .validate import clean_page

logger = logging.getLogger(__name__)

MIN_SAMPLE_HOURS = 1
MAX_SAMPLE_HOURS = 720
MAX_SAMPLE_ROWS = 50_000
MIN_VERIFY_PAGE_SIZE = 1
MAX_VERIFY_PAGE_SIZE = 50_000
MAX_VERIFY_ROWS = 1_000_000


def _schema_failure_message(schema_errors: list[str], system_errors: list[str]) -> str:
    parts = []
    if schema_errors:
        parts.append("schema: " + "; ".join(schema_errors))
    if system_errors:
        parts.append("system fields: " + "; ".join(system_errors))
    return " | ".join(parts) or "source contract check failed"


def _load_contract(
    settings: Settings,
    manifest: dict[str, Any],
    client: SocrataClient,
) -> tuple[dict[str, Any], Any, dict[str, Any] | None, Any]:
    """Read metadata and hidden-field samples exactly once for a check."""

    manifest_dataset_id = manifest["dataset_id"]
    if manifest_dataset_id != settings.dataset_id:
        raise SchemaError(
            f"Manifest dataset {manifest_dataset_id!r} does not match settings "
            f"{settings.dataset_id!r}"
        )

    metadata = client.metadata()
    schema = check_metadata(metadata, manifest)
    sample = client.recent_sample([":id", ":updated_at", "unique_key"])
    system = check_system_fields(sample, manifest)
    return metadata, schema, sample, system


def _row_ids(rows: list[dict[str, Any]]) -> list[str]:
    ids: list[str] = []
    for row in rows:
        row_id = row.get(":id")
        if row_id is None or str(row_id) == "":
            raise SocrataError("A fetched row is missing the :id system field")
        ids.append(str(row_id))
    return ids


def _reconcile_ids(
    ids: list[str], source_count: int | None
) -> dict[str, Any]:
    unique_ids = len(set(ids))
    duplicate_rows = len(ids) - unique_ids
    errors: list[str] = []
    if duplicate_rows:
        errors.append(f"pagination returned {duplicate_rows} duplicate :id value(s)")
    if source_count is not None and len(ids) != source_count:
        errors.append(f"fetched {len(ids)} rows but source count is {source_count}")
    return {
        "fetched_rows": len(ids),
        "unique_ids": unique_ids,
        "duplicate_rows": duplicate_rows,
        "source_count": source_count,
        "ok": not errors,
        "errors": errors,
    }


def probe_dataset(
    settings: Settings | None = None,
    client: SocrataClient | None = None,
) -> dict[str, Any]:
    """Read metadata and one sample row without writing any data."""

    settings = settings or Settings.from_env()
    manifest = load_manifest()
    client = client or SocrataClient(settings)
    metadata, schema, sample, system = _load_contract(settings, manifest, client)

    source_updated_at: datetime | None = None
    source_error: str | None = None
    try:
        source_updated_at = client.source_updated_at(metadata)
    except SocrataError as exc:
        source_error = str(exc)

    return {
        "dataset_id": metadata.get("id"),
        "dataset_name": metadata.get("name"),
        "source_updated_at_utc": (
            source_updated_at.isoformat() if source_updated_at else None
        ),
        "source_updated_error": source_error,
        "schema_ok": schema.ok,
        "schema_errors": schema.errors,
        "schema_hash": schema.schema_hash,
        "system_fields_ok": system.ok,
        "system_field_errors": system.errors,
        "sample": sample,
        "metadata_column_count": len(metadata_columns(metadata)),
    }


def verify_window(
    settings: Settings | None = None,
    start: datetime | None = None,
    end: datetime | None = None,
    page_size: int = 500,
    client: SocrataClient | None = None,
) -> dict[str, Any]:
    """Fetch a bounded window to exhaustion and reconcile it with the source count."""

    if start is None or end is None:
        raise ValueError("start and end are required")
    if start.tzinfo is None or end.tzinfo is None:
        raise ValueError("start and end must be timezone-aware")
    if start >= end:
        raise ValueError("start must be earlier than end")
    if not MIN_VERIFY_PAGE_SIZE <= page_size <= MAX_VERIFY_PAGE_SIZE:
        raise ValueError(
            f"page_size must be between {MIN_VERIFY_PAGE_SIZE} and "
            f"{MAX_VERIFY_PAGE_SIZE}"
        )

    settings = settings or Settings.from_env()
    client = client or SocrataClient(settings)
    source_count = client.count_updated_window(start, end)
    if source_count > MAX_VERIFY_ROWS:
        raise ValueError(
            f"window has {source_count} rows, above the verifier cap of "
            f"{MAX_VERIFY_ROWS:,}; narrow the window"
        )

    ids: list[str] = []
    pages = 0
    for page in client.iter_updated_window(
        start,
        end,
        [":id", ":updated_at"],
        page_size=page_size,
        max_rows=MAX_VERIFY_ROWS + 1,
    ):
        pages += 1
        ids.extend(_row_ids(page))
        if len(ids) > MAX_VERIFY_ROWS:
            raise ValueError(
                f"window exceeded the verifier cap of {MAX_VERIFY_ROWS:,} rows"
            )

    reconciliation = _reconcile_ids(ids, source_count)
    return {
        "window_start_utc": start.isoformat(),
        "window_end_utc": end.isoformat(),
        "page_size": page_size,
        "pages": pages,
        **reconciliation,
    }


def fetch_sample(
    settings: Settings | None = None,
    hours: int = 6,
    limit: int = 5_000,
    manifest_path: Path | str | None = None,
    client: SocrataClient | None = None,
) -> dict[str, Any]:
    """Fetch, validate, and write one bounded ``:updated_at`` window locally."""

    if not MIN_SAMPLE_HOURS <= hours <= MAX_SAMPLE_HOURS:
        raise ValueError(
            f"hours must be between {MIN_SAMPLE_HOURS} and {MAX_SAMPLE_HOURS}"
        )
    if not 1 <= limit <= MAX_SAMPLE_ROWS:
        raise ValueError(f"limit must be between 1 and {MAX_SAMPLE_ROWS}")

    settings = settings or Settings.from_env()
    manifest = load_manifest(manifest_path)
    client = client or SocrataClient(settings)
    metadata, schema, _sample, system = _load_contract(settings, manifest, client)
    if not schema.ok or not system.ok:
        raise SchemaError(_schema_failure_message(schema.errors, system.errors))

    source_updated_at = client.source_updated_at(metadata)
    window_end = source_updated_at
    window_start = window_end - timedelta(hours=hours)
    page_size = min(limit, settings.page_size, 5_000)

    logger.info(
        "Fetching :updated_at window %s to %s (limit=%s)",
        window_start.isoformat(),
        window_end.isoformat(),
        limit,
    )
    pages = list(
        client.iter_updated_window(
            window_start,
            window_end,
            manifest["selected_fields"],
            page_size=page_size,
            max_rows=limit,
        )
    )
    rows = [row for page in pages for row in page]
    if not rows:
        raise IngestError(
            "No rows were returned for the selected window; "
            "increase --hours or verify the source update time"
        )

    ids = _row_ids(rows)
    source_window_rows: int | None = None
    count_warning: str | None = None
    try:
        source_window_rows = client.count_updated_window(window_start, window_end)
    except SocrataError as exc:
        count_warning = f"Could not count source window: {exc}"
        logger.warning(count_warning)

    limited = len(rows) >= limit and (
        source_window_rows is None or source_window_rows > len(rows)
    )
    if limited:
        reconciliation = _reconcile_ids(ids, None)
    else:
        if source_window_rows is None:
            raise ValidationError(
                "Could not verify completeness: source count unavailable; "
                "refusing to write a non-capped batch"
            )
        reconciliation = _reconcile_ids(ids, source_window_rows)
    if not reconciliation["ok"]:
        raise ValidationError(
            "Pagination incomplete: " + "; ".join(reconciliation["errors"])
        )

    ingested_at = datetime.now(timezone.utc)
    clean_frame, validation = clean_page(
        rows,
        manifest["selected_fields"],
        ingested_at=ingested_at,
    )
    if count_warning:
        validation.warnings.append(count_warning)
    if limited:
        validation.warnings.append(
            "Sample cap reached; rows are the first :id-ordered pages, not a "
            "representative analytical sample"
        )

    if not validation.ok:
        raise ValidationError(
            "Batch failed validation: " + "; ".join(validation.errors)
        )

    settings.raw_dir.mkdir(parents=True, exist_ok=True)
    start_token = window_start.strftime("%Y%m%dT%H%M%SZ")
    end_token = window_end.strftime("%Y%m%dT%H%M%SZ")
    output_path = (
        settings.raw_dir / f"socrata_window_{start_token}_{end_token}.parquet"
    )
    clean_frame.to_parquet(output_path, index=False)

    summary: dict[str, Any] = {
        "dataset_id": manifest["dataset_id"],
        "source_updated_at_utc": source_updated_at.isoformat(),
        "window_start_utc": window_start.isoformat(),
        "window_end_utc": window_end.isoformat(),
        "fetched_at_utc": ingested_at.isoformat(),
        "schema_hash": schema.schema_hash,
        "rows_fetched": len(rows),
        "rows_written": len(clean_frame),
        "source_window_rows": source_window_rows,
        "limited_by_sample_cap": limited,
        "pagination_check": reconciliation,
        "validation": asdict(validation),
        "output_path": str(output_path),
        "query_fields": manifest["selected_fields"],
    }
    summary_path = output_path.with_suffix(".json")
    summary_path.write_text(
        json.dumps(summary, indent=2, default=str) + "\n", encoding="utf-8"
    )
    summary["summary_path"] = str(summary_path)
    return summary
