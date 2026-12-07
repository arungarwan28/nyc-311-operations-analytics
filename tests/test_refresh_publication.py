from __future__ import annotations

import json
import re
from datetime import date
from pathlib import Path

import pytest
import yaml

from nyc311.analysis import run_analysis
from nyc311.checkpoint import RunHistory
from nyc311.publication import (
    STATUS_EXPORT_FAILURE,
    deployment_allowed,
    publish_status,
    write_fallback_status,
)
from phase3_support import (
    NOW,
    RUN_ID,
    failed_record,
    make_row,
    make_store,
    success_record,
)

ROOT = Path(__file__).resolve().parents[1]
WORKFLOW = ROOT / ".github" / "workflows" / "refresh.yml"


def _analyzed_store(tmp_path: Path, manifest: dict):
    paths = make_store(
        tmp_path,
        manifest,
        [
            make_row(
                "one",
                created="2026-11-02T10:00:00",
                closed="2026-11-02T12:00:00",
            )
        ],
        history=[success_record()],
    )
    out = tmp_path / "site-data"
    run_analysis(
        paths,
        out_dir=out,
        as_of=date(2026, 12, 3),
        generated_at=NOW,
        min_n=1,
    )
    return paths, out


def test_deployment_gate_accepts_only_a_successful_status_step() -> None:
    assert deployment_allowed("success") is True
    for outcome in ("failure", "cancelled", "skipped"):
        assert deployment_allowed(outcome) is False


def test_successful_status_export_opens_the_gate(
    tmp_path: Path, manifest: dict
) -> None:
    paths, out = _analyzed_store(tmp_path, manifest)

    path = publish_status(paths, out_dir=out)
    payload = json.loads(path.read_text(encoding="utf-8"))

    assert payload["state"] in {"ok", "warn"}
    assert deployment_allowed("success") is True


def test_missing_dashboard_writes_missing_status_without_creating_one(
    tmp_path: Path,
    manifest: dict,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    paths, out = _analyzed_store(tmp_path, manifest)
    dashboard = out / "dashboard.json"
    dashboard.unlink()
    monkeypatch.delenv("PUBLICATION_FAILURE", raising=False)

    from scripts.refresh_publication import main as refresh_main

    assert (
        refresh_main(
            [
                "export",
                "--data-dir",
                str(paths.root),
                "--out-dir",
                str(out),
            ]
        )
        == 0
    )
    capsys.readouterr()

    status = json.loads((out / "status.json").read_text(encoding="utf-8"))
    assert status["state"] == "missing"
    assert status["ok"] is False
    assert status["dashboard_run_id"] is None
    assert "MissingDashboardError" in (status["error"] or "")
    assert not dashboard.exists()
    assert deployment_allowed("success") is True


def test_failed_last_attempt_with_missing_dashboard_reports_failed(
    tmp_path: Path,
    manifest: dict,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    paths, out = _analyzed_store(tmp_path, manifest)
    dashboard = out / "dashboard.json"
    dashboard.unlink()
    history = RunHistory.load(paths.state_dir / "runs.json")
    history.records.append(failed_record())
    history.save(paths.state_dir / "runs.json")
    monkeypatch.delenv("PUBLICATION_FAILURE", raising=False)

    from scripts.refresh_publication import main as refresh_main

    assert (
        refresh_main(
            [
                "export",
                "--data-dir",
                str(paths.root),
                "--out-dir",
                str(out),
            ]
        )
        == 0
    )
    capsys.readouterr()

    status = json.loads((out / "status.json").read_text(encoding="utf-8"))
    assert status["state"] == "failed"
    assert status["ok"] is False
    assert "LastRunFailedError" in (status["error"] or "")
    assert not dashboard.exists()
    assert deployment_allowed("success") is True


def test_failure_branch_preserves_dashboard_and_opens_the_gate(
    tmp_path: Path, manifest: dict
) -> None:
    paths, out = _analyzed_store(tmp_path, manifest)
    dashboard = out / "dashboard.json"
    before = dashboard.read_bytes()

    path = publish_status(
        paths,
        out_dir=out,
        failure="analysis failed; replay",
    )
    payload = json.loads(path.read_text(encoding="utf-8"))

    assert payload["state"] == "failed"
    assert payload["error"] == "analysis failed; replay"
    assert dashboard.read_bytes() == before
    assert deployment_allowed("success") is True


@pytest.mark.parametrize("stale_run_id", ["20261202T120000Z-stale000", None])
def test_stale_dashboard_writes_failed_status_preserves_dashboard_and_opens_gate(
    tmp_path: Path,
    manifest: dict,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    stale_run_id: str | None,
) -> None:
    paths, out = _analyzed_store(tmp_path, manifest)
    dashboard = out / "dashboard.json"
    payload = json.loads(dashboard.read_text(encoding="utf-8"))
    payload["meta"]["run_id"] = stale_run_id
    dashboard.write_text(json.dumps(payload), encoding="utf-8")
    before = dashboard.read_bytes()
    monkeypatch.delenv("PUBLICATION_FAILURE", raising=False)

    from scripts.refresh_publication import main as refresh_main

    # The status step must succeed (exit 0) so the gate stays open and the
    # failed banner can be deployed over the previous dashboard.
    assert (
        refresh_main(
            [
                "export",
                "--data-dir",
                str(paths.root),
                "--out-dir",
                str(out),
            ]
        )
        == 0
    )
    capsys.readouterr()

    status = json.loads((out / "status.json").read_text(encoding="utf-8"))
    assert status["state"] == "failed"
    assert status["ok"] is False
    assert status["dashboard_run_id"] == stale_run_id
    assert "StaleDashboardError" in (status["error"] or "")
    if stale_run_id is None:
        assert "no meta.run_id" in status["error"]
    else:
        assert stale_run_id in status["error"]
        assert RUN_ID in status["error"]
    assert dashboard.read_bytes() == before
    assert deployment_allowed("success") is True


def test_stale_dashboard_with_empty_run_history_uses_checkpoint_run_id(
    tmp_path: Path,
    manifest: dict,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    paths, out = _analyzed_store(tmp_path, manifest)
    dashboard = out / "dashboard.json"
    payload = json.loads(dashboard.read_text(encoding="utf-8"))
    stale_run_id = "20261202T120000Z-stale000"
    payload["meta"]["run_id"] = stale_run_id
    dashboard.write_text(json.dumps(payload), encoding="utf-8")
    before = dashboard.read_bytes()
    (paths.state_dir / "runs.json").unlink()
    monkeypatch.delenv("PUBLICATION_FAILURE", raising=False)

    from scripts.refresh_publication import main as refresh_main

    assert (
        refresh_main(
            [
                "export",
                "--data-dir",
                str(paths.root),
                "--out-dir",
                str(out),
            ]
        )
        == 0
    )
    capsys.readouterr()

    status = json.loads((out / "status.json").read_text(encoding="utf-8"))
    assert status["state"] == "failed"
    assert status["ok"] is False
    assert status["dashboard_run_id"] == stale_run_id
    assert "StaleDashboardError" in (status["error"] or "")
    assert RUN_ID in (status["error"] or "")
    assert dashboard.read_bytes() == before
    assert deployment_allowed("success") is True


def test_malformed_dashboard_is_a_stale_failure_not_an_exception(
    tmp_path: Path,
    manifest: dict,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    variants = {
        "root-list": b"[]",
        "meta-list": b'{"meta": []}',
        "meta-null": b'{"meta": null}',
        "invalid-utf8": b"\xff\xfe",
    }
    monkeypatch.delenv("PUBLICATION_FAILURE", raising=False)

    from scripts.refresh_publication import main as refresh_main

    for label, raw in variants.items():
        case_dir = tmp_path / label
        case_dir.mkdir()
        paths, out = _analyzed_store(case_dir, manifest)
        dashboard = out / "dashboard.json"
        dashboard.write_bytes(raw)
        before = dashboard.read_bytes()

        assert (
            refresh_main(
                [
                    "export",
                    "--data-dir",
                    str(paths.root),
                    "--out-dir",
                    str(out),
                ]
            )
            == 0
        ), label
        capsys.readouterr()

        status = json.loads((out / "status.json").read_text(encoding="utf-8"))
        assert status["state"] == "failed", label
        assert status["ok"] is False, label
        assert "StaleDashboardError" in (status["error"] or ""), label
        assert "no meta.run_id" in status["error"], label
        assert dashboard.read_bytes() == before, label
        assert deployment_allowed("success") is True, label


def test_unreadable_prior_status_remains_a_failure(
    tmp_path: Path,
    manifest: dict,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    variants = {
        "invalid-utf8": b"\xff\xfe",
        "root-list": b"[]",
        "missing-state": b"{}",
        "unknown-state": b'{"state": "unknown"}',
    }
    monkeypatch.delenv("PUBLICATION_FAILURE", raising=False)

    from scripts.refresh_publication import main as refresh_main

    for label, raw in variants.items():
        case_dir = tmp_path / label
        case_dir.mkdir()
        paths, out = _analyzed_store(case_dir, manifest)
        dashboard = out / "dashboard.json"
        dashboard_before = dashboard.read_bytes()
        (out / "status.json").write_bytes(raw)

        assert (
            refresh_main(
                [
                    "export",
                    "--data-dir",
                    str(paths.root),
                    "--out-dir",
                    str(out),
                ]
            )
            == 0
        ), label
        capsys.readouterr()

        status = json.loads((out / "status.json").read_text(encoding="utf-8"))
        assert status["state"] == "failed", label
        assert status["ok"] is False, label
        assert "previous status could not be read" in status["error"], label
        assert dashboard.read_bytes() == dashboard_before, label
        assert deployment_allowed("success") is True, label


def test_failed_status_export_writes_fallback_and_closes_the_gate(
    tmp_path: Path, manifest: dict
) -> None:
    paths, out = _analyzed_store(tmp_path, manifest)
    dashboard = out / "dashboard.json"
    before = dashboard.read_bytes()

    def failing_exporter(*_args: object, **_kwargs: object) -> Path:
        raise RuntimeError("simulated export-status failure")

    with pytest.raises(RuntimeError):
        publish_status(paths, out_dir=out, exporter=failing_exporter)

    path = write_fallback_status(out)
    payload = json.loads(path.read_text(encoding="utf-8"))

    assert payload["state"] == "failed"
    assert payload["error"] == STATUS_EXPORT_FAILURE
    assert dashboard.read_bytes() == before
    assert deployment_allowed("failure") is False


def _eval_expression(
    expression: str,
    outcomes: dict[str, str],
    *,
    failed: bool = False,
    hashes: bool = True,
) -> object:
    """Evaluate the small expression subset used by refresh.yml.

    This is a test-only mirror of GitHub's condition operators.  It deliberately
    models the implicit ``success()`` applied to an ``if`` without a status
    function; callers use ``_eval_if`` for conditions.
    """

    expression = expression.strip()
    if expression.startswith("${{") and expression.endswith("}}"):
        expression = expression[3:-2].strip()
    expression = expression.replace("always()", "True")
    expression = expression.replace("failure()", "failed")
    expression = expression.replace("success()", "not failed")
    expression = expression.replace(
        "hashFiles('site-data/*.json') != ''", "hashes"
    )
    expression = re.sub(
        r"steps\.([a-z_]+)\.outcome", r"outcomes.get('\1')", expression
    )
    expression = expression.replace("&&", " and ").replace("||", " or ")
    if re.search(
        r"\b(steps\.|always\(|failure\(|success\(|hashFiles)", expression
    ):
        raise AssertionError(f"unsupported workflow expression: {expression}")
    return eval(
        expression,
        {"__builtins__": {}},
        {"outcomes": outcomes, "failed": failed, "hashes": hashes},
    )


def _eval_if(
    step: dict,
    outcomes: dict[str, str],
    *,
    failed: bool = False,
    hashes: bool = True,
) -> bool:
    condition = step.get("if")
    assert condition, f"step has no if: {step.get('name') or step.get('uses')}"
    value = bool(
        _eval_expression(
            condition, outcomes, failed=failed, hashes=hashes
        )
    )
    if not re.search(r"\b(always|failure|success)\(\)", condition):
        value = value and not failed
    return value


def test_workflow_gates_publish_steps_by_behavior() -> None:
    workflow = WORKFLOW.read_text(encoding="utf-8")
    job = yaml.safe_load(workflow)["jobs"]["refresh"]
    steps = job["steps"]
    by_name = {step.get("name"): step for step in steps}
    by_uses = {step.get("uses"): step for step in steps}

    update = by_name["Apply one incremental update"]
    analyze = by_name["Build analysis exports"]
    status = by_name["Publish an honest status"]
    fallback = by_name["Write fallback failure status"]
    store = by_name["Save store cache"]
    site = by_name["Save published site data"]
    assemble = by_name["Assemble the published site"]
    configure = by_uses["actions/configure-pages@v5"]
    upload = by_uses["actions/upload-pages-artifact@v3"]
    deploy = by_name["Deploy to GitHub Pages"]
    final_failure = by_name[
        "Fail when the update, analysis, or status export did not succeed"
    ]

    assert "scripts/refresh_publication.py export" in status["run"]
    assert "scripts/refresh_publication.py fallback" in fallback["run"]

    success = {
        "update": "success",
        "analyze": "success",
        "status": "success",
        "fallback_status": "skipped",
        "assemble": "success",
        "configure_pages": "success",
        "upload_pages": "success",
        "deployment": "success",
    }
    update_failure = {
        **success,
        "update": "failure",
        "analyze": "skipped",
        "status": "success",
    }
    analysis_failure = {
        **success,
        "analyze": "failure",
        "status": "success",
    }
    status_failure = {
        **success,
        "status": "failure",
        "fallback_status": "success",
        "assemble": "skipped",
        "configure_pages": "skipped",
        "upload_pages": "skipped",
        "deployment": "skipped",
    }

    # Analysis runs only after a successful update.  If it ran after a failed
    # update it could overwrite the previous dashboard.
    assert _eval_if(analyze, success, failed=False) is True
    assert _eval_if(analyze, update_failure, failed=True) is False

    # The status step must survive every earlier failure; the fallback must run
    # only after a failed status and must not open any publish gate.
    assert _eval_if(status, update_failure, failed=True) is True
    assert _eval_if(status, status_failure, failed=True) is True
    assert _eval_if(fallback, success, failed=False) is False
    assert _eval_if(fallback, analysis_failure, failed=True) is False
    assert _eval_if(fallback, status_failure, failed=True) is True

    # Store cache: save exactly when update succeeded, even after analysis or
    # status failures; never after an update failure.
    assert _eval_if(store, success, failed=False) is True
    assert _eval_if(store, analysis_failure, failed=True) is True
    assert _eval_if(store, status_failure, failed=True) is True
    assert _eval_if(store, update_failure, failed=True) is False

    # Published-site cache, assembly, configure, upload, and deploy: open only
    # after status success, and each later step requires its predecessor.
    assert _eval_if(site, success, failed=False) is True
    assert _eval_if(site, analysis_failure, failed=True) is True
    assert _eval_if(site, status_failure, failed=True) is False
    assert _eval_if(site, success, hashes=False) is False

    assert _eval_if(assemble, success, failed=False) is True
    assert _eval_if(assemble, analysis_failure, failed=True) is True
    assert _eval_if(assemble, status_failure, failed=True) is False

    assert _eval_if(configure, success, failed=False) is True
    assert _eval_if(configure, analysis_failure, failed=True) is True
    assert _eval_if(configure, status_failure, failed=True) is False
    assemble_failure = {**analysis_failure, "assemble": "failure"}
    assert _eval_if(configure, assemble_failure, failed=True) is False

    assert _eval_if(upload, success, failed=False) is True
    assert _eval_if(upload, analysis_failure, failed=True) is True
    assert _eval_if(upload, status_failure, failed=True) is False
    configure_failure = {**analysis_failure, "configure_pages": "failure"}
    assert _eval_if(upload, configure_failure, failed=True) is False

    assert _eval_if(deploy, success, failed=False) is True
    assert _eval_if(deploy, analysis_failure, failed=True) is True
    assert _eval_if(deploy, status_failure, failed=True) is False
    upload_failure = {**analysis_failure, "upload_pages": "failure"}
    assert _eval_if(deploy, upload_failure, failed=True) is False

    # Case 2 also covers an update failure (not just an analysis failure): the
    # status export still succeeds, so every publish step must run without an
    # accidental update-success requirement.
    for step in (site, assemble, configure, upload, deploy):
        assert _eval_if(step, update_failure, failed=True) is True

    # The final failure step must run for any non-success update/analyze/status,
    # including a cancelled or skipped analyze, and only for those failures.
    assert _eval_if(final_failure, update_failure, failed=True) is True
    assert _eval_if(final_failure, analysis_failure, failed=True) is True
    assert _eval_if(final_failure, status_failure, failed=True) is True
    for outcome in ("cancelled", "skipped"):
        assert (
            _eval_if(
                final_failure,
                {**success, "analyze": outcome},
                failed=False,
            )
            is True
        )
    assert _eval_if(final_failure, success, failed=False) is False
    only_deploy_failure = {**success, "deployment": "failure"}
    assert _eval_if(final_failure, only_deploy_failure, failed=True) is False

    # The first-run update step must contain the documented worst-case bulk
    # window (536,897 / 5,000 = 108 pages at the 60s request timeout), and
    # the job must contain both step timeouts plus at least 30 minutes for
    # setup, status, assembly, upload, and deployment.
    assert update["timeout-minutes"] >= 108
    assert analyze["timeout-minutes"] > 0
    assert job["timeout-minutes"] >= (
        update["timeout-minutes"] + analyze["timeout-minutes"] + 30
    )

    assert all(
        "fallback_status.outcome" not in (step.get("if") or "")
        for step in steps
    )


def test_publication_failure_expression_handles_cancelled_and_skipped_analyze() -> None:
    workflow = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    steps = workflow["jobs"]["refresh"]["steps"]
    status = next(
        step for step in steps if step.get("name") == "Publish an honest status"
    )
    expression = status["env"]["PUBLICATION_FAILURE"]
    outcomes = {
        "update": "success",
        "analyze": "success",
        "status": "success",
        "fallback_status": "skipped",
        "assemble": "success",
        "configure_pages": "success",
        "upload_pages": "success",
        "deployment": "success",
    }

    assert _eval_expression(expression, outcomes) == ""
    # Reverting the analyze test to `== 'failure'` makes both of these empty.
    for outcome in ("cancelled", "skipped", "failure"):
        assert _eval_expression(
            expression, {**outcomes, "analyze": outcome}
        ) == "analysis failed; see the refresh workflow log"
    assert _eval_expression(
        expression, {**outcomes, "update": "failure", "analyze": "skipped"}
    ) == "update failed; see the refresh workflow log"


def test_publication_cli_export_reads_failure_env_and_fallback_writes_failed(
    tmp_path: Path,
    manifest: dict,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    paths, out = _analyzed_store(tmp_path, manifest)
    (out / "status.json").unlink()
    monkeypatch.setenv("PUBLICATION_FAILURE", "update failed; replay")

    from scripts.refresh_publication import main as refresh_main

    assert (
        refresh_main(
            [
                "export",
                "--data-dir",
                str(paths.root),
                "--out-dir",
                str(out),
            ]
        )
        == 0
    )
    capsys.readouterr()
    status = json.loads((out / "status.json").read_text(encoding="utf-8"))
    assert status["state"] == "failed"
    assert status["error"] == "update failed; replay"

    assert refresh_main(["fallback", "--out-dir", str(out)]) == 0
    capsys.readouterr()
    status = json.loads((out / "status.json").read_text(encoding="utf-8"))
    assert status["state"] == "failed"
    assert status["error"] == STATUS_EXPORT_FAILURE

    blocked = tmp_path / "blocked"
    blocked.write_text("not a directory", encoding="utf-8")
    assert (
        refresh_main(
            [
                "export",
                "--data-dir",
                str(paths.root),
                "--out-dir",
                str(blocked),
            ]
        )
        == 1
    )


def test_replay_reports_all_three_cases(
    tmp_path: Path, manifest: dict
) -> None:
    paths, out = _analyzed_store(tmp_path, manifest)

    from scripts.refresh_publication import replay_publication

    report = replay_publication(
        paths.root,
        out,
        work_dir=tmp_path / "replay",
        site_dir=ROOT / "site",
    )

    assert report["ok"] is True
    cases = report["cases"]
    assert cases["success"]["state"] in {"ok", "warn"}
    assert cases["success"]["deployment_allowed"] is True
    assert cases["success"]["assembly_created"] is True
    assert cases["failure_branch"]["state"] == "failed"
    assert cases["failure_branch"]["dashboard_preserved"] is True
    assert cases["failure_branch"]["deployment_allowed"] is True
    assert cases["failure_branch"]["assembly_created"] is True
    assert cases["status_export_failure"]["export_failed"] is True
    assert cases["status_export_failure"]["state"] == "failed"
    assert cases["status_export_failure"]["dashboard_preserved"] is True
    assert cases["status_export_failure"]["deployment_allowed"] is False
    assert cases["status_export_failure"]["assembly_created"] is False
    assert not (tmp_path / "replay" / "status-export-failure-site").exists()
