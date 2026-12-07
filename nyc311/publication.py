"""Publication contract for the refresh workflow.

The workflow runs these status-export and fallback functions directly.  Each
publish step gates on the status step's outcome; ``deployment_allowed`` mirrors
that rule for the replay and tests.  Only a successful status step may save or
deploy the site; a fallback failed status is written for diagnosis but never
opens the deployment gate.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Callable

from .analysis import export_status
from .exports import atomic_write_json
from .paths import DataPaths

STATUS_EXPORT_FAILURE = "status export failed; see the refresh workflow log"

Exporter = Callable[..., Path]


def deployment_allowed(status_outcome: str) -> bool:
    """Return whether the publish steps may run after the status step.

    The gate deliberately ignores the fallback step's outcome.  A fallback
    failed status is written for diagnosis, but it must never turn a failed
    status export into a deployment.
    """

    return status_outcome == "success"


def fallback_status_payload() -> dict[str, Any]:
    """Return the minimal failed status written when export-status fails."""

    return {
        "version": 1,
        "state": "failed",
        "ok": False,
        "error": STATUS_EXPORT_FAILURE,
        "dashboard_run_id": None,
    }


def write_fallback_status(out_dir: Path) -> Path:
    """Write the fallback failed status atomically."""

    return atomic_write_json(
        Path(out_dir) / "status.json", fallback_status_payload()
    )


def publish_status(
    paths: DataPaths,
    *,
    out_dir: Path,
    failure: str | None = None,
    exporter: Exporter = export_status,
) -> Path:
    """Write the publication status, optionally forcing a failed state.

    ``exporter`` is injectable so the replay and tests can force the
    export-status failure branch without a test-only hook in the CLI.
    """

    return exporter(paths, out_dir=Path(out_dir), failure=failure)
