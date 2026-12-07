"""Run the refresh workflow's publication steps outside GitHub Actions.

The commands mirror ``.github/workflows/refresh.yml`` and use the same
``nyc311.publication`` functions:

    export    run ``export-status``; reads ``PUBLICATION_FAILURE`` from the
              environment, as the workflow does
    fallback  write the minimal failed status used when export-status fails
    gate      evaluate the deployment gate from a status step outcome
    replay    copy a demo store/site and exercise the success, failure-branch,
              and status-export-failure cases without modifying the originals;
              assemble ``_site`` only when the gate opens

The replay is a local diagnostic.  It does not run GitHub Actions, upload an
artifact, or deploy anything.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import tempfile
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from nyc311.paths import DataPaths  # noqa: E402
from nyc311.publication import (  # noqa: E402
    deployment_allowed,
    publish_status,
    write_fallback_status,
)


def _read_status(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def _export(args: argparse.Namespace) -> int:
    failure = args.failure or os.environ.get("PUBLICATION_FAILURE") or None
    paths = DataPaths(Path(args.data_dir))
    try:
        path = publish_status(
            paths, out_dir=Path(args.out_dir), failure=failure
        )
    except Exception as exc:  # noqa: BLE001 - the workflow fallback handles it
        print(
            f"status export failed: {type(exc).__name__}: {exc}",
            file=sys.stderr,
        )
        return 1
    payload = _read_status(path)
    print(json.dumps({"status_path": str(path), "state": payload.get("state")}))
    return 0


def _fallback(args: argparse.Namespace) -> int:
    path = write_fallback_status(Path(args.out_dir))
    print(json.dumps({"status_path": str(path), "state": "failed"}))
    return 0


def _gate(args: argparse.Namespace) -> int:
    allowed = deployment_allowed(args.status_outcome)
    print("true" if allowed else "false")
    return 0 if allowed else 1


def _assemble_if_allowed(
    site_dir: Path | None,
    out_dir: Path,
    destination: Path,
    allowed: bool,
) -> bool:
    """Mirror the workflow's assemble step, but only when the gate is open."""

    if not allowed:
        return False
    destination.mkdir(parents=True, exist_ok=True)
    if site_dir is not None:
        shutil.copytree(site_dir, destination, dirs_exist_ok=True)
    data_dir = destination / "data"
    if data_dir.exists():
        shutil.rmtree(data_dir)
    data_dir.mkdir()
    for path in out_dir.glob("*.json"):
        shutil.copy2(path, data_dir / path.name)
    return True


def replay_publication(
    data_dir: Path,
    out_dir: Path,
    *,
    work_dir: Path | None = None,
    site_dir: Path | None = None,
) -> dict[str, Any]:
    """Copy the inputs and exercise the three publication cases.

    The source store and site-data are never modified.  The report records the
    resulting status state, whether the previous dashboard survived, the
    deployment gate, and whether the assemble step produced ``_site`` for each
    case.
    """

    data_dir = Path(data_dir).resolve()
    out_dir = Path(out_dir).resolve()
    site_dir = Path(site_dir).resolve() if site_dir is not None else None
    if not data_dir.is_dir():
        raise FileNotFoundError(f"data directory not found: {data_dir}")
    if not out_dir.is_dir():
        raise FileNotFoundError(f"site-data directory not found: {out_dir}")
    if site_dir is not None and not site_dir.is_dir():
        raise FileNotFoundError(f"site directory not found: {site_dir}")

    if work_dir is None:
        work = Path(tempfile.mkdtemp(prefix="nyc311-replay-"))
    else:
        work = Path(work_dir).resolve()
        if work.exists() and any(work.iterdir()):
            raise FileExistsError(
                f"replay work directory is not empty: {work}"
            )
        work.mkdir(parents=True, exist_ok=True)

    replay_data = work / "data"
    replay_site = work / "site-data"
    shutil.copytree(data_dir, replay_data)
    shutil.copytree(out_dir, replay_site)
    paths = DataPaths(replay_data)
    report: dict[str, Any] = {"work_dir": str(work), "cases": {}}

    # Case 1: a successful analysis; a plain export runs and the gate opens.
    (replay_site / "status.json").unlink(missing_ok=True)
    status_path = publish_status(paths, out_dir=replay_site)
    success = _read_status(status_path)
    success_allowed = deployment_allowed("success")
    report["cases"]["success"] = {
        "state": success.get("state"),
        "deployment_allowed": success_allowed,
        "assembly_created": _assemble_if_allowed(
            site_dir,
            replay_site,
            work / "success-site",
            success_allowed,
        ),
    }

    # Case 2: update/analyze failed. The failure branch writes a failed status
    # and the status step still succeeds, so the previous dashboard is
    # deployed with an honest failed banner.
    dashboard = replay_site / "dashboard.json"
    dashboard_before = dashboard.read_bytes()
    status_path = publish_status(
        paths,
        out_dir=replay_site,
        failure="analysis failed; replay",
    )
    failure = _read_status(status_path)
    failure_allowed = deployment_allowed("success")
    report["cases"]["failure_branch"] = {
        "state": failure.get("state"),
        "error": failure.get("error"),
        "dashboard_preserved": dashboard.read_bytes() == dashboard_before,
        "deployment_allowed": failure_allowed,
        "assembly_created": _assemble_if_allowed(
            site_dir,
            replay_site,
            work / "failure-site",
            failure_allowed,
        ),
    }

    # Case 3: the status export itself fails. The fallback writes a failed
    # status, but the status step failed, so the deployment gate stays closed
    # and no save, assemble, upload, or deploy step may run.
    dashboard_before = dashboard.read_bytes()

    def _failing_exporter(*_args: object, **_kwargs: object) -> Path:
        raise RuntimeError("simulated export-status failure")

    export_failed = False
    try:
        publish_status(
            paths, out_dir=replay_site, exporter=_failing_exporter
        )
    except RuntimeError:
        export_failed = True
    fallback_path = write_fallback_status(replay_site)
    fallback = _read_status(fallback_path)
    failure_allowed = deployment_allowed("failure")
    report["cases"]["status_export_failure"] = {
        "export_failed": export_failed,
        "state": fallback.get("state"),
        "error": fallback.get("error"),
        "dashboard_preserved": dashboard.read_bytes() == dashboard_before,
        "deployment_allowed": failure_allowed,
        "assembly_created": _assemble_if_allowed(
            site_dir,
            replay_site,
            work / "status-export-failure-site",
            failure_allowed,
        ),
    }

    cases = report["cases"]
    report["ok"] = bool(
        cases["success"]["state"] in {"ok", "warn"}
        and cases["success"]["deployment_allowed"]
        and cases["success"]["assembly_created"]
        and cases["failure_branch"]["state"] == "failed"
        and cases["failure_branch"]["dashboard_preserved"]
        and cases["failure_branch"]["deployment_allowed"]
        and cases["failure_branch"]["assembly_created"]
        and cases["status_export_failure"]["export_failed"]
        and cases["status_export_failure"]["state"] == "failed"
        and cases["status_export_failure"]["dashboard_preserved"]
        and not cases["status_export_failure"]["deployment_allowed"]
        and not cases["status_export_failure"]["assembly_created"]
    )
    return report


def _replay(args: argparse.Namespace) -> int:
    report = replay_publication(
        Path(args.data_dir),
        Path(args.out_dir),
        work_dir=Path(args.work_dir) if args.work_dir else None,
        site_dir=Path(args.site_dir) if args.site_dir else None,
    )
    print(json.dumps(report, indent=2))
    return 0 if report["ok"] else 1


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    export = sub.add_parser(
        "export", help="Run export-status the way refresh.yml does."
    )
    export.add_argument("--data-dir", default="data")
    export.add_argument("--out-dir", default="site-data")
    export.add_argument("--failure", default=None)

    fallback = sub.add_parser(
        "fallback", help="Write the fallback failed status."
    )
    fallback.add_argument("--out-dir", default="site-data")

    gate = sub.add_parser("gate", help="Evaluate the deployment gate.")
    gate.add_argument(
        "--status-outcome",
        required=True,
        choices=("success", "failure", "cancelled", "skipped"),
    )

    replay = sub.add_parser(
        "replay", help="Replay the three publication cases."
    )
    replay.add_argument("--data-dir", required=True)
    replay.add_argument("--out-dir", required=True)
    replay.add_argument("--work-dir", default=None)
    replay.add_argument(
        "--site-dir",
        default=None,
        help="Static site to copy into each assembled _site (for example site).",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.command == "export":
        return _export(args)
    if args.command == "fallback":
        return _fallback(args)
    if args.command == "gate":
        return _gate(args)
    return _replay(args)


if __name__ == "__main__":
    raise SystemExit(main())
