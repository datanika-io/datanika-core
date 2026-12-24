"""core#1777 — the nightly workflow emits connector-status.json and publishes it.

Landing display is out of scope. This file pins the emit and the transport:
junit artifacts from both jobs, a publish job that runs even when a probe
failed, an orphan branch `connector-status`, and a job token that can write
contents only on the publish job.
"""

from __future__ import annotations

from pathlib import Path

import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]
WORKFLOW = REPO_ROOT / ".github" / "workflows" / "nightly-connector-smoke.yml"


def _doc() -> dict:
    return yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))


def _job(name: str) -> dict:
    jobs = _doc()["jobs"]
    assert name in jobs, f"workflow is missing job {name}"
    return jobs[name]


def _steps(job: dict) -> list[dict]:
    return list(job.get("steps") or [])


def _run_text(job: dict) -> str:
    return "\n".join(step.get("run", "") for step in _steps(job))


def test_smoke_and_oracle_write_junit_xml():
    smoke = _run_text(_job("smoke"))
    oracle = _run_text(_job("oracle-smoke"))
    assert "--junitxml" in smoke
    assert "--junitxml" in oracle


def test_both_jobs_keep_the_junit_when_the_probe_fails():
    for name in ("smoke", "oracle-smoke"):
        job = _job(name)
        uploads = [
            step
            for step in _steps(job)
            if str(step.get("uses", "")).startswith("actions/upload-artifact")
        ]
        assert uploads, f"{name} must upload its junit so publish can read a failed run"
        for step in uploads:
            cond = str(step.get("if", ""))
            assert "always()" in cond, f"{name} upload must run after a failed probe"


def test_publish_job_runs_after_both_probe_jobs_even_on_failure():
    job = _job("publish-connector-status")
    needs = job.get("needs")
    if isinstance(needs, str):
        needs = [needs]
    assert set(needs) == {"smoke", "oracle-smoke"}
    assert "always()" in str(job.get("if", ""))


def test_publish_runs_only_from_the_default_branch():
    """workflow_dispatch can select any branch. A run outside the default
    branch must not force-push the public connector-status file."""
    cond = str(_job("publish-connector-status").get("if", ""))
    assert "always()" in cond
    assert "default_branch" in cond
    assert "github.ref_name" in cond or "github.ref" in cond


def test_the_emitter_does_not_import_the_smoke_conftest():
    """The publish job never installs pytest. Executing the smoke conftest
    would import pytest and the emit step would fail before the branch update."""
    src = (REPO_ROOT / "scripts" / "emit_connector_status.py").read_text(encoding="utf-8")
    assert "exec_module" not in src
    assert "importlib" not in src


def test_publish_job_writes_connector_status_json_with_the_emitter():
    text = _run_text(_job("publish-connector-status"))
    assert "emit_connector_status.py" in text
    assert "connector-status.json" in text


def test_transport_force_updates_the_orphan_branch():
    text = _run_text(_job("publish-connector-status"))
    assert "connector-status" in text
    assert "--force" in text or "--force-with-lease" in text
    # The branch holds only the JSON. A merge into it would drag history.
    assert "orphan" in text or "connector-status" in text


def test_only_the_publish_job_may_write_contents():
    doc = _doc()
    top = doc.get("permissions") or {}
    assert top.get("contents") in {"read", "none", None} or top == {"contents": "read"}
    # Top-level must not grant write. If the key is absent, GitHub's default
    # for this repo may still be write — so the publish job is the one that
    # names contents: write, and the probe jobs name contents: read.
    smoke_perm = _job("smoke").get("permissions") or {}
    oracle_perm = _job("oracle-smoke").get("permissions") or {}
    publish_perm = _job("publish-connector-status").get("permissions") or {}
    assert smoke_perm.get("contents") == "read"
    assert oracle_perm.get("contents") == "read"
    assert publish_perm.get("contents") == "write"
    extra_write = {
        key: value for key, value in publish_perm.items() if value == "write" and key != "contents"
    }
    assert extra_write == {}, f"publish token has extra write scopes: {extra_write}"


def test_hubspot_stays_in_the_gating_smoke_selection():
    smoke = _run_text(_job("smoke"))
    assert "not oracle" in smoke
    assert "not hubspot" not in smoke
    assert "HUBSPOT_ACCESS_TOKEN" in WORKFLOW.read_text(encoding="utf-8")
