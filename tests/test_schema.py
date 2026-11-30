from __future__ import annotations

from nyc311.schema import check_metadata, check_system_fields


def test_manifest_contract_passes(manifest: dict, metadata: dict) -> None:
    result = check_metadata(metadata, manifest)

    assert result.ok
    assert result.errors == []
    assert len(result.schema_hash) == 12
    assert result.columns["unique_key"] == "text"


def test_missing_required_field_fails(manifest: dict, metadata: dict) -> None:
    metadata["columns"] = [
        column
        for column in metadata["columns"]
        if column["fieldName"] != "closed_date"
    ]

    result = check_metadata(metadata, manifest)

    assert not result.ok
    assert any("closed_date" in error for error in result.errors)


def test_changed_field_type_fails(manifest: dict, metadata: dict) -> None:
    for column in metadata["columns"]:
        if column["fieldName"] == "latitude":
            column["dataTypeName"] = "text"

    result = check_metadata(metadata, manifest)

    assert not result.ok
    assert any("latitude" in error for error in result.errors)


def test_wrong_dataset_id_fails(manifest: dict, metadata: dict) -> None:
    metadata["id"] = "not-the-right-dataset"

    result = check_metadata(metadata, manifest)

    assert not result.ok
    assert any("Dataset id changed" in error for error in result.errors)


def test_system_fields_present(manifest: dict) -> None:
    sample = {
        ":id": "row-1",
        ":updated_at": "2026-11-22T01:00:00.000",
        "unique_key": "1001",
    }

    result = check_system_fields(sample, manifest)

    assert result.ok


def test_missing_updated_at_fails(manifest: dict) -> None:
    sample = {":id": "row-1", "unique_key": "1001"}

    result = check_system_fields(sample, manifest)

    assert not result.ok
    assert any(":updated_at" in error for error in result.errors)


def test_empty_probe_fails(manifest: dict) -> None:
    result = check_system_fields(None, manifest)

    assert not result.ok
    assert any("no rows" in error.lower() for error in result.errors)
