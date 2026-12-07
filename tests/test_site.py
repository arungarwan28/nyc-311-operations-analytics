from __future__ import annotations

from datetime import date
from pathlib import Path

from nyc311.checkpoint import Checkpoint
from nyc311.exports import build_dashboard
from nyc311.marts import build_mart_pack
from nyc311.quality import run_quality_checks
from phase3_support import NOW, RUN_ID, make_row, make_store

ROOT = Path(__file__).resolve().parents[1]
SITE = ROOT / "site"

ANCHORS = (
    "demo-banner",
    "status-banner",
    "empty-state",
    "content",
    "kpis",
    "forecast",
    "monthly-chart",
    "recommendations",
    "agency-table",
    "borough-table",
    "complaint-mix",
    "aging",
    "geography-table",
    "quality",
    "insights",
    "definitions",
)

DASHBOARD_KEYS = (
    "version",
    "meta",
    "summary",
    "monthly",
    "agencies",
    "agency_complaint_types",
    "boroughs",
    "complaint_mix",
    "complaint_types",
    "geography",
    "open_aging",
    "data_quality",
    "insights",
    "recommendations",
    "forecast",
    "definitions",
    "suppression",
)


def test_site_assets_reference_the_published_files() -> None:
    html = (SITE / "index.html").read_text(encoding="utf-8")
    script = (SITE / "app.js").read_text(encoding="utf-8")

    for anchor in ANCHORS:
        assert f'id="{anchor}"' in html
    for path in (
        "data/dashboard.json",
        "data/status.json",
        "data/insights.json",
    ):
        assert path in script
    assert "styles.css" in html
    assert "app.js" in html


def test_dashboard_exports_every_section_the_site_reads(
    tmp_path: Path, manifest: dict
) -> None:
    paths = make_store(
        tmp_path,
        manifest,
        [make_row("one", created="2026-11-02T10:00:00")],
    )
    quality = run_quality_checks(
        paths,
        detail_start=date(2024, 12, 1),
        history_start=date(2020, 1, 1),
        as_of=date(2026, 12, 3),
        generated_at=NOW,
        expected_months=["2026-11"],
    )
    pack = build_mart_pack(
        paths,
        as_of=date(2026, 12, 3),
        built_at=NOW,
        min_n=1,
        quality_report=quality,
    )
    checkpoint = Checkpoint.load(paths.state_dir / "checkpoint.json")
    assert checkpoint is not None

    dashboard = build_dashboard(
        pack=pack,
        checkpoint=checkpoint,
        quality=quality,
        generated_at=NOW,
        as_of=date(2026, 12, 3),
        run_id=RUN_ID,
        source_updated_at=NOW,
        top_n=5,
        min_n=1,
    )

    assert set(DASHBOARD_KEYS) <= set(dashboard)
    assert dashboard["forecast"]["available"] is False
    assert isinstance(dashboard["recommendations"], list)
    assert dashboard["suppression"]["min_sample"] == 1
