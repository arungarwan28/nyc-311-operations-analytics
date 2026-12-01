from __future__ import annotations

from pathlib import Path
from typing import Any, Sequence

import pytest

from nyc311.config import Settings
from nyc311.contract import ContractResult, verify_contract
from nyc311.errors import SchemaError


class StubClient:
    def __init__(
        self,
        metadata: dict[str, Any],
        sample: dict[str, Any] | None = None,
    ) -> None:
        self._metadata = metadata
        self._sample = sample
        self.metadata_calls = 0
        self.sample_calls = 0

    def metadata(self) -> dict[str, Any]:
        self.metadata_calls += 1
        return self._metadata

    def recent_sample(self, fields: Sequence[str]) -> dict[str, Any] | None:
        self.sample_calls += 1
        assert list(fields) == [":id", ":updated_at", "unique_key"]
        return self._sample


def settings(dataset_id: str = "erm2-nwe9") -> Settings:
    return Settings(
        dataset_id=dataset_id,
        raw_dir=Path("data/raw"),
        timeout_seconds=5,
        max_retries=2,
        page_size=10,
    )


def test_verify_contract_reads_metadata_and_system_sample_once(
    metadata: dict, manifest: dict
) -> None:
    sample = {
        ":id": "row-1",
        ":updated_at": "2026-11-22T01:00:00.000",
        "unique_key": "1001",
    }
    client = StubClient(metadata, sample)

    result = verify_contract(settings(), manifest, client)

    assert isinstance(result, ContractResult)
    assert result.metadata is metadata
    assert result.sample is sample
    assert result.schema.ok
    assert result.system.ok
    assert client.metadata_calls == 1
    assert client.sample_calls == 1


def test_verify_contract_rejects_manifest_dataset_mismatch(
    metadata: dict, manifest: dict
) -> None:
    client = StubClient(metadata)

    with pytest.raises(SchemaError, match="does not match settings"):
        verify_contract(settings("other-dataset"), manifest, client)

    assert client.metadata_calls == 0
    assert client.sample_calls == 0


def test_verify_contract_reports_missing_system_field(
    metadata: dict, manifest: dict
) -> None:
    client = StubClient(
        metadata,
        {
            ":id": "row-1",
            "unique_key": "1001",
        },
    )

    result = verify_contract(settings(), manifest, client)

    assert result.schema.ok
    assert not result.system.ok
    assert any(":updated_at" in error for error in result.system.errors)
