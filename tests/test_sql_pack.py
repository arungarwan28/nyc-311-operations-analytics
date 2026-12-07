from __future__ import annotations

from datetime import date
from pathlib import Path

import duckdb

from nyc311.analysis import run_analysis
from phase3_support import NOW, make_row, make_store


def test_sql_pack_runs_against_fresh_marts(
    tmp_path: Path, manifest: dict
) -> None:
    paths = make_store(
        tmp_path,
        manifest,
        [
            make_row(
                "closed",
                created="2026-11-02T10:00:00",
                closed="2026-11-02T12:00:00",
                agency="DSNY",
                complaint_type="Noise",
            ),
            make_row(
                "open",
                created="2026-11-03T10:00:00",
                agency="DOB",
                complaint_type="Elevator",
                borough="BROOKLYN",
            ),
        ],
        snapshot_rows=[
            make_row(
                "snapshot",
                created="2024-06-01T10:00:00",
                borough="BROOKLYN",
            )
        ],
    )
    run_analysis(
        paths,
        out_dir=tmp_path / "site-data",
        as_of=date(2026, 12, 3),
        generated_at=NOW,
        min_n=1,
    )

    sql_dir = Path(__file__).resolve().parents[1] / "sql"
    files = sorted(sql_dir.glob("*.sql"))
    assert len(files) == 7

    for path in files:
        sql = path.read_text(encoding="utf-8").replace(
            "data/mart", str(paths.mart_dir)
        )
        connection = duckdb.connect()
        try:
            connection.execute(sql).fetchall()
        finally:
            connection.close()
