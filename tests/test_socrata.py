from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import Mock
from urllib.parse import parse_qs, unquote_plus, urlparse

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
def test_latest_updated_at_reads_newest_row_timestamp(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    responses.add(
        responses.GET,
        settings.resource_url,
        json=[{"max_updated_at": "2026-12-02T02:45:44.355Z"}],
        status=200,
    )

    client = SocrataClient(settings, sleep=lambda _: None)

    assert client.latest_updated_at() == datetime(
        2026, 12, 2, 2, 45, 44, 355000, tzinfo=timezone.utc
    )
    query = unquote_plus(responses.calls[0].request.url or "")
    assert "$select=max(:updated_at)" in query


@responses.activate
def test_latest_updated_at_allows_an_empty_dataset(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    responses.add(
        responses.GET,
        settings.resource_url,
        json=[{"max_updated_at": None}],
        status=200,
    )

    client = SocrataClient(settings, sleep=lambda _: None)

    assert client.latest_updated_at() is None


@responses.activate
def test_latest_updated_at_rejects_an_invalid_value(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    responses.add(
        responses.GET,
        settings.resource_url,
        json=[{"max_updated_at": "not-a-timestamp"}],
        status=200,
    )

    client = SocrataClient(settings, sleep=lambda _: None)

    with pytest.raises(SocrataError, match="Invalid latest"):
        client.latest_updated_at()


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


def _query_param(url: str | None, name: str) -> str:
    parsed = urlparse(url or "")
    return parse_qs(parsed.query)[name][0]


@responses.activate
def test_count_created_window_uses_floating_nyc_bounds(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    responses.add(
        responses.GET,
        settings.resource_url,
        json=[{"count": "7"}],
        status=200,
    )

    client = SocrataClient(settings, sleep=lambda _: None)
    count = client.count_created_window(
        datetime(2025, 3, 9),
        datetime(2025, 3, 10),
    )

    assert count == 7
    assert _query_param(responses.calls[0].request.url, "$where") == (
        "created_date >= '2025-03-09T00:00:00.000' "
        "AND created_date < '2025-03-10T00:00:00.000'"
    )


@responses.activate
def test_count_created_window_keeps_floating_bounds_across_dst(
    tmp_path: Path,
) -> None:
    settings = make_settings(tmp_path)
    for _ in range(2):
        responses.add(
            responses.GET,
            settings.resource_url,
            json=[{"count": "0"}],
            status=200,
        )

    client = SocrataClient(settings, sleep=lambda _: None)
    client.count_created_window(datetime(2025, 3, 9), datetime(2025, 3, 10))
    client.count_created_window(datetime(2025, 11, 2), datetime(2025, 11, 3))

    assert _query_param(responses.calls[0].request.url, "$where") == (
        "created_date >= '2025-03-09T00:00:00.000' "
        "AND created_date < '2025-03-10T00:00:00.000'"
    )
    assert _query_param(responses.calls[1].request.url, "$where") == (
        "created_date >= '2025-11-02T00:00:00.000' "
        "AND created_date < '2025-11-03T00:00:00.000'"
    )


def test_count_created_window_rejects_aware_bounds(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    client = SocrataClient(settings, sleep=lambda _: None)

    with pytest.raises(ValueError, match="naive"):
        client.count_created_window(
            datetime(2025, 1, 1, tzinfo=timezone.utc),
            datetime(2025, 2, 1, tzinfo=timezone.utc),
        )


def test_count_created_window_rejects_inverted_bounds(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    client = SocrataClient(settings, sleep=lambda _: None)

    with pytest.raises(ValueError, match="earlier"):
        client.count_created_window(
            datetime(2025, 2, 1),
            datetime(2025, 1, 1),
        )


@responses.activate
def test_count_created_window_preserves_milliseconds(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    responses.add(
        responses.GET,
        settings.resource_url,
        json=[{"count": "1"}],
        status=200,
    )

    client = SocrataClient(settings, sleep=lambda _: None)
    client.count_created_window(
        datetime(2026, 11, 30, 0, 0, 0, 609253),
        datetime(2026, 11, 30, 12, 34, 56, 609253),
    )

    assert _query_param(responses.calls[0].request.url, "$where") == (
        "created_date >= '2026-11-30T00:00:00.609' "
        "AND created_date < '2026-11-30T12:34:56.609'"
    )


@responses.activate
def test_count_created_window_open_only_filters_closed(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    responses.add(
        responses.GET,
        settings.resource_url,
        json=[{"count": "3"}],
        status=200,
    )

    client = SocrataClient(settings, sleep=lambda _: None)
    client.count_created_window(
        datetime(2025, 1, 1),
        datetime(2025, 2, 1),
        open_only=True,
    )

    assert _query_param(responses.calls[0].request.url, "$where") == (
        "created_date >= '2025-01-01T00:00:00.000' "
        "AND created_date < '2025-02-01T00:00:00.000' "
        "AND closed_date IS NULL"
    )


@responses.activate
def test_count_open_before_filters_by_cutoff(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    responses.add(
        responses.GET,
        settings.resource_url,
        json=[{"count": "5"}],
        status=200,
    )

    client = SocrataClient(settings, sleep=lambda _: None)
    count = client.count_open_before(datetime(2020, 1, 1))

    assert count == 5
    assert _query_param(responses.calls[0].request.url, "$where") == (
        "created_date < '2020-01-01T00:00:00.000' "
        "AND closed_date IS NULL"
    )


@responses.activate
def test_count_open_before_rejects_aware_cutoff(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    client = SocrataClient(settings, sleep=lambda _: None)

    with pytest.raises(ValueError, match="naive"):
        client.count_open_before(datetime(2020, 1, 1, tzinfo=timezone.utc))


@responses.activate
def test_count_created_window_rejects_malformed_count(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    responses.add(
        responses.GET,
        settings.resource_url,
        json=[{"count": "not-a-number"}],
        status=200,
    )

    client = SocrataClient(settings, sleep=lambda _: None)
    with pytest.raises(SocrataError):
        client.count_created_window(
            datetime(2025, 1, 1),
            datetime(2025, 2, 1),
        )


@responses.activate
def test_iter_created_window_uses_csv_keyset_pages(tmp_path: Path) -> None:
    settings = make_settings(tmp_path, page_size=2)
    responses.add(
        responses.GET,
        settings.resource_csv_url,
        body=(
            ":id,created_date\n"
            "row-1,2025-01-01T00:00:00\n"
            "row-2,2025-01-01T00:00:01\n"
        ),
        status=200,
        content_type="text/csv",
    )
    responses.add(
        responses.GET,
        settings.resource_csv_url,
        body=":id,created_date\nrow-3,2025-01-01T00:00:02\n",
        status=200,
        content_type="text/csv",
    )

    client = SocrataClient(settings, sleep=lambda _: None)
    pages = list(
        client.iter_created_window(
            datetime(2025, 1, 1),
            datetime(2025, 2, 1),
            [":id", "created_date"],
            page_size=2,
        )
    )

    assert [len(page) for page in pages] == [2, 1]
    assert pages[0][0][":id"] == "row-1"
    assert responses.calls[0].request.headers["Accept"] == "text/csv"
    second_where = _query_param(responses.calls[1].request.url, "$where")
    assert ":id > 'row-2'" in second_where


@responses.activate
def test_iter_created_window_parses_quoted_csv_fields(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    responses.add(
        responses.GET,
        settings.resource_csv_url,
        body=(
            ':id,complaint_type\n'
            'row-1,"Noise, Residential"\n'
            'row-2,"Line\nBreak"\n'
        ),
        status=200,
        content_type="text/csv",
    )

    client = SocrataClient(settings, sleep=lambda _: None)
    pages = list(
        client.iter_created_window(
            datetime(2025, 1, 1),
            datetime(2025, 2, 1),
            [":id", "complaint_type"],
            page_size=50,
        )
    )

    assert pages[0][0]["complaint_type"] == "Noise, Residential"
    assert pages[0][1]["complaint_type"] == "Line\nBreak"


@responses.activate
def test_iter_created_window_retries_server_errors(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    responses.add(responses.GET, settings.resource_csv_url, status=503)
    responses.add(
        responses.GET,
        settings.resource_csv_url,
        body=":id\nrow-1\n",
        status=200,
        content_type="text/csv",
    )

    client = SocrataClient(settings, sleep=lambda _: None)
    pages = list(
        client.iter_created_window(
            datetime(2025, 1, 1),
            datetime(2025, 2, 1),
            [":id"],
        )
    )

    assert len(pages) == 1
    assert len(responses.calls) == 2


@responses.activate
def test_iter_created_window_requires_id_column(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    responses.add(
        responses.GET,
        settings.resource_csv_url,
        body="unique_key\n123\n",
        status=200,
        content_type="text/csv",
    )

    client = SocrataClient(settings, sleep=lambda _: None)
    with pytest.raises(SocrataError, match=":id"):
        list(
            client.iter_created_window(
                datetime(2025, 1, 1),
                datetime(2025, 2, 1),
                [":id"],
            )
        )


def test_iter_created_window_rejects_invalid_page_size(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    client = SocrataClient(settings, sleep=lambda _: None)

    with pytest.raises(ValueError, match="page_size"):
        client.iter_created_window(
            datetime(2025, 1, 1),
            datetime(2025, 2, 1),
            [":id"],
            page_size=50_001,
        )


def test_created_window_pages_use_backfill_timeout(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    captured: dict[str, object] = {}

    class FakeResponse:
        status_code = 200
        headers: dict[str, str] = {}
        content = b":id\nrow-1\n"
        text = ":id\nrow-1\n"

    def fake_get(url, params=None, timeout=None, headers=None):
        captured["params"] = params
        captured["timeout"] = timeout
        captured["headers"] = headers
        return FakeResponse()

    session = requests.Session()
    session.get = Mock(side_effect=fake_get)  # type: ignore[method-assign]
    client = SocrataClient(settings, session=session, sleep=lambda _: None)

    pages = list(
        client.iter_created_window(
            datetime(2025, 1, 1),
            datetime(2025, 2, 1),
            [":id"],
        )
    )

    assert len(pages) == 1
    assert captured["timeout"] == 240
    assert captured["headers"] == {"Accept": "text/csv"}
    assert captured["params"]["$limit"] == 50_000


@responses.activate
def test_iter_created_window_stops_on_empty_page(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    responses.add(
        responses.GET,
        settings.resource_csv_url,
        body=":id\n",
        status=200,
        content_type="text/csv",
    )

    client = SocrataClient(settings, sleep=lambda _: None)
    pages = list(
        client.iter_created_window(
            datetime(2025, 1, 1),
            datetime(2025, 2, 1),
            [":id"],
        )
    )

    assert pages == []
    assert len(responses.calls) == 1


@responses.activate
def test_iter_created_window_respects_max_rows(tmp_path: Path) -> None:
    settings = make_settings(tmp_path, page_size=2)
    responses.add(
        responses.GET,
        settings.resource_csv_url,
        body=":id\nrow-1\nrow-2\n",
        status=200,
        content_type="text/csv",
    )

    client = SocrataClient(settings, sleep=lambda _: None)
    pages = list(
        client.iter_created_window(
            datetime(2025, 1, 1),
            datetime(2025, 2, 1),
            [":id"],
            page_size=2,
            max_rows=1,
        )
    )

    assert [len(page) for page in pages] == [1]
    assert len(responses.calls) == 1


def test_iter_created_window_rejects_aware_bounds(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    client = SocrataClient(settings, sleep=lambda _: None)

    with pytest.raises(ValueError, match="naive"):
        client.iter_created_window(
            datetime(2025, 1, 1, tzinfo=timezone.utc),
            datetime(2025, 2, 1, tzinfo=timezone.utc),
            [":id"],
        )


@responses.activate
def test_iter_created_window_handles_utf8_bom(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    responses.add(
        responses.GET,
        settings.resource_csv_url,
        body=b"\xef\xbb\xbf:id\nrow-1\n",
        status=200,
        content_type="text/csv",
    )

    client = SocrataClient(settings, sleep=lambda _: None)
    pages = list(
        client.iter_created_window(
            datetime(2025, 1, 1),
            datetime(2025, 2, 1),
            [":id"],
        )
    )

    assert pages[0][0][":id"] == "row-1"
