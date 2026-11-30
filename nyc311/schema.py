"""Schema-manifest loading and source-contract checks."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

DEFAULT_MANIFEST_PATH = (
    Path(__file__).resolve().parent.parent / "config" / "schema_manifest.json"
)


@dataclass
class SchemaCheck:
    """Result of comparing the live source metadata with the pinned manifest."""

    ok: bool
    errors: list[str] = field(default_factory=list)
    schema_hash: str = ""
    columns: dict[str, str] = field(default_factory=dict)


def load_manifest(path: Path | str | None = None) -> dict[str, Any]:
    manifest_path = Path(path) if path is not None else DEFAULT_MANIFEST_PATH
    with manifest_path.open(encoding="utf-8") as handle:
        manifest = json.load(handle)

    for key in ("dataset_id", "required_fields", "system_fields", "selected_fields"):
        if key not in manifest:
            raise ValueError(f"Schema manifest is missing {key!r}: {manifest_path}")

    return manifest


def metadata_columns(metadata: dict[str, Any]) -> dict[str, str]:
    """Return API field name -> Socrata data type."""

    return {
        column["fieldName"]: column.get("dataTypeName", "unknown")
        for column in metadata.get("columns", [])
        if "fieldName" in column
    }


def check_metadata(metadata: dict[str, Any], manifest: dict[str, Any]) -> SchemaCheck:
    """Fail if a required field is missing or has changed type."""

    errors: list[str] = []

    metadata_id = metadata.get("id")
    if metadata_id != manifest["dataset_id"]:
        errors.append(
            f"Dataset id changed: expected {manifest['dataset_id']!r}, got {metadata_id!r}"
        )

    columns = metadata_columns(metadata)
    required_fields: dict[str, str] = manifest["required_fields"]

    for field_name, expected_type in required_fields.items():
        if field_name not in columns:
            errors.append(f"Required field is missing from metadata: {field_name}")
        elif columns[field_name] != expected_type:
            errors.append(
                f"Field {field_name!r} changed type: "
                f"expected {expected_type!r}, got {columns[field_name]!r}"
            )

    schema_material = json.dumps(
        sorted(required_fields.items()), separators=(",", ":")
    ).encode("utf-8")
    schema_hash = hashlib.sha256(schema_material).hexdigest()[:12]

    return SchemaCheck(
        ok=not errors,
        errors=errors,
        schema_hash=schema_hash,
        columns=columns,
    )


def check_system_fields(
    sample_row: dict[str, Any] | None, manifest: dict[str, Any]
) -> SchemaCheck:
    """Confirm that the hidden Socrata fields needed for incremental loads are readable."""

    errors: list[str] = []
    if not sample_row:
        errors.append("System-field probe returned no rows")
    else:
        for field_name in manifest["system_fields"]:
            if field_name not in sample_row or sample_row[field_name] in (None, ""):
                errors.append(f"Required system field is unavailable: {field_name}")

    return SchemaCheck(ok=not errors, errors=errors)
