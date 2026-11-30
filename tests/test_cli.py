from __future__ import annotations

import pytest

from nyc311 import cli


def test_verify_window_parser_rejects_naive_timestamp() -> None:
    parser = cli.build_parser()

    with pytest.raises(SystemExit):
        parser.parse_args(
            [
                "verify-window",
                "--start",
                "2026-11-30T00:00:00",
                "--end",
                "2026-11-30T00:00:01+00:00",
            ]
        )


def test_verify_window_parser_accepts_utc_z_timestamp() -> None:
    parser = cli.build_parser()
    args = parser.parse_args(
        [
            "verify-window",
            "--start",
            "2026-11-30T00:00:00Z",
            "--end",
            "2026-11-30T00:00:01Z",
        ]
    )

    assert args.start.tzinfo is not None
    assert args.end.tzinfo is not None


def test_verify_window_ok_exits_zero(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cli, "verify_window", lambda *args, **kwargs: {"ok": True})

    exit_code = cli.main(
        [
            "verify-window",
            "--start",
            "2026-11-30T00:00:00Z",
            "--end",
            "2026-11-30T00:00:01Z",
        ]
    )

    assert exit_code == 0


def test_verify_window_failure_exits_one(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cli, "verify_window", lambda *args, **kwargs: {"ok": False})

    exit_code = cli.main(
        [
            "verify-window",
            "--start",
            "2026-11-30T00:00:00Z",
            "--end",
            "2026-11-30T00:00:01Z",
        ]
    )

    assert exit_code == 1
