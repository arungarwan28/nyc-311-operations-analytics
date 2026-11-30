from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import Mock
from urllib.parse import unquote_plus

import pytest
import requests
import responses

from nyc311.config import Settings
from nyc311.errors import SocrataError
from nyc311.socrata import SocrataClient


def make_settings(tmp_path: Path, page_size: int = 2) -> Settings:
    return Settings(
        dataset_id="erm2-nwe9",
        api_base="https://data.cityofnewyork.us",
        raw_dir=tmp_path,
        timeout_seconds=5,
        max_retries=3,
        page_size=page_size,
    )


@responses.activate
def test_metadata_and_source_timestamp(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    responses.add(
        responses.GET,
        settings.metadata_url,
        json={"id": "erm2-nwe9", "rowsUpdatedAt": 1795315032, "columns": []},
        status=200,
    )

    client = SocrataClient(settings, sleep=lambda _: None)
    metadata = client.metadata()
    source_time = client.source_updated_at(metadata)

    assert metadata["id"] == "erm2-nwe9"
    assert source_time.tzinfo is not None
    assert source_time.year == 2026


@responses.activate
def test_iter_updated_window_uses_keyset_pagination(tmp_path: Path) -> None:
    settings = make_settings(tmp_path, page_size=2)
    responses.add(
        responses.GET,
        settings.resource_url,
        json=[
            {":id": "row-1", ":updated_at": "2026-11-22T01:00:00.000"},
            {":id": "row-2", ":updated_at": "2026-11-22T01:00:00.000"},
        ],
        status=200,
    )
    responses.add(
        responses.GET,
        settings.resource_url,
        json=[{":id": "row-3", ":updated_at": "2026-11-22T01:00:00.000"}],
        status=200,
    )

    client = SocrataClient(settings, sleep=lambda _: None)
    pages = list(
        client.iter_updated_window(
            datetime(2026, 11, 21, tzinfo=timezone.utc),
            datetime(2026, 11, 22, tzinfo=timezone.utc),
            [":id", ":updated_at", "unique_key"],
            page_size=2,
        )
    )

    assert len(pages) == 2
    assert len(pages[0]) == 2
    assert len(pages[1]) == 1
    second_url = unquote_plus(responses.calls[1].request.url or "")
    assert ":id > 'row-2'" in second_url


@responses.activate
def test_iter_updated_window_respects_max_rows(tmp_path: Path) -> None:
    settings = make_settings(tmp_path, page_size=2)
    responses.add(
        responses.GET,
        settings.resource_url,
        json=[
            {":id": "row-1", ":updated_at": "2026-11-22T01:00:00.000"},
            {":id": "row-2", ":updated_at": "2026-11-22T01:00:00.000"},
        ],
        status=200,
    )

    client = SocrataClient(settings, sleep=lambda _: None)
    pages = list(
        client.iter_updated_window(
            datetime(2026, 11, 21, tzinfo=timezone.utc),
            datetime(2026, 11, 22, tzinfo=timezone.utc),
            [":id", ":updated_at"],
            page_size=2,
            max_rows=1,
        )
    )

    assert len(pages) == 1
    assert len(pages[0]) == 1


@responses.activate
def test_metadata_retries_server_errors_then_succeeds(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    responses.add(responses.GET, settings.metadata_url, status=500)
    responses.add(
        responses.GET,
        settings.metadata_url,
        json={"id": "erm2-nwe9", "rowsUpdatedAt": 1795315032, "columns": []},
        status=200,
    )

    client = SocrataClient(settings, sleep=lambda _: None)
    metadata = client.metadata()

    assert metadata["id"] == "erm2-nwe9"
    assert len(responses.calls) == 2


@responses.activate
def test_metadata_does_not_retry_client_errors(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    responses.add(responses.GET, settings.metadata_url, status=400, body="bad query")

    client = SocrataClient(settings, sleep=lambda _: None)

    with pytest.raises(SocrataError):
        client.metadata()

    assert len(responses.calls) == 1


@responses.activate
def test_metadata_honors_retry_after(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    delays: list[float] = []
    responses.add(
        responses.GET,
        settings.metadata_url,
        status=429,
        headers={"Retry-After": "0"},
    )
    responses.add(
        responses.GET,
        settings.metadata_url,
        json={"id": "erm2-nwe9", "rowsUpdatedAt": 1795315032, "columns": []},
        status=200,
    )

    client = SocrataClient(settings, sleep=delays.append)
    metadata = client.metadata()

    assert metadata["id"] == "erm2-nwe9"
    assert len(responses.calls) == 2
    assert delays


def test_metadata_retries_connection_failure(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)

    class FakeResponse:
        status_code = 200
        headers = {}
        text = "ok"

        def json(self) -> dict:
            return {"id": "erm2-nwe9", "rowsUpdatedAt": 1795315032, "columns": []}

    session = requests.Session()
    session.get = Mock(  # type: ignore[method-assign]
        side_effect=[requests.ConnectionError("temporary failure"), FakeResponse()]
    )
    client = SocrataClient(settings, session=session, sleep=lambda _: None)

    metadata = client.metadata()

    assert metadata["id"] == "erm2-nwe9"
    assert session.get.call_count == 2


def test_iter_updated_window_rejects_invalid_page_size(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    client = SocrataClient(settings, sleep=lambda _: None)

    with pytest.raises(ValueError, match="page_size"):
        list(
            client.iter_updated_window(
                datetime(2026, 11, 21, tzinfo=timezone.utc),
                datetime(2026, 11, 22, tzinfo=timezone.utc),
                [":id"],
                page_size=0,
            )
        )


@responses.activate
def test_count_updated_window_parses_source_count(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    responses.add(
        responses.GET,
        settings.resource_url,
        json=[{"n": "42"}],
        status=200,
    )

    client = SocrataClient(settings, sleep=lambda _: None)
    count = client.count_updated_window(
        datetime(2026, 11, 21, tzinfo=timezone.utc),
        datetime(2026, 11, 22, tzinfo=timezone.utc),
    )

    assert count == 42
