"""Shared live Socrata contract verification."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from .config import Settings
from .errors import SchemaError
from .schema import SchemaCheck, check_metadata, check_system_fields
from .socrata import SocrataClient


@dataclass(frozen=True)
class ContractResult:
    """One metadata/system-field read shared by probe, sample, and pipelines."""

    metadata: dict[str, Any]
    schema: SchemaCheck
    sample: dict[str, Any] | None
    system: SchemaCheck


def verify_contract(
    settings: Settings,
    manifest: dict[str, Any],
    client: SocrataClient,
) -> ContractResult:
    """Read metadata and hidden-field samples exactly once for a contract check."""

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
    return ContractResult(
        metadata=metadata,
        schema=schema,
        sample=sample,
        system=system,
    )
