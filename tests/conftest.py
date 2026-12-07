from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
TESTS = Path(__file__).resolve().parent
if str(TESTS) not in sys.path:
    sys.path.insert(0, str(TESTS))


@pytest.fixture(scope="session")
def manifest() -> dict:
    return json.loads(
        (ROOT / "config" / "schema_manifest.json").read_text(encoding="utf-8")
    )


@pytest.fixture()
def sample_rows() -> list[dict]:
    return json.loads(
        (Path(__file__).parent / "fixtures" / "sample_page.json").read_text(
            encoding="utf-8"
        )
    )


@pytest.fixture()
def metadata(manifest: dict) -> dict:
    return {
        "id": manifest["dataset_id"],
        "name": "311 Service Requests from 2020 to Present",
        "rowsUpdatedAt": 1795315032,
        "columns": [
            {"fieldName": field, "dataTypeName": data_type}
            for field, data_type in manifest["required_fields"].items()
        ],
    }
