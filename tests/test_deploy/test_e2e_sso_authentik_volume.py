"""A leftover Authentik volume must not be what the next e2e-sso start migrates.

A previous run can exit before Cleanup Authentik reaches `down -v`. The next
`up -d` then migrates the partial `authentik-pg` volume, Authentik exits on
`relation "authentik_tenants_domain" already exists`, and the specs never start.
That classifier result is UNMEASURED.

The start step removes project `e2e` before `up -d`. This job is the only holder
of `staging-e2e-sso`, and `cancel-in-progress` is false, so that reset does not
meet a sibling run's IdP. A reset outside that group would.
"""

from __future__ import annotations

from tests.test_deploy._workflows import all_jobs, job, job_steps

_START = "Start Authentik on staging server"
_RESET = "docker compose -p e2e -f docker-compose.test.yml down -v"
_UP = "docker compose -p e2e -f docker-compose.test.yml up -d"


def _commands(body: str) -> list[str]:
    return [
        line.strip()
        for line in body.splitlines()
        if line.strip() and not line.strip().startswith("#")
    ]


def _start_body() -> str:
    step = next(step for step in job_steps("e2e-sso") if step.get("name") == _START)
    body = step.get("run")
    assert isinstance(body, str) and body.strip()
    return body


def test_start_resets_project_e2e_before_up() -> None:
    """The start path fails this test while `up -d` can meet a dirty volume."""
    commands = _commands(_start_body())
    resets = [line for line in commands if _RESET in line]
    starts = [line for line in commands if _UP in line]
    assert resets, f"start step has no fail-closed `{_RESET}`"
    assert starts, f"start step has no `{_UP}`"
    assert commands.index(resets[0]) < commands.index(starts[0])
    reset = resets[0]
    assert "||" not in reset
    assert "2>/dev/null" not in reset
    assert "cd /opt/datanika/e2e-sso &&" in reset
    for line in commands:
        if "docker compose" in line and "-p e2e" not in line:
            raise AssertionError(f"compose command is not pinned to project e2e: {line}")
        if "docker compose" in line and "docker-compose.test.yml" not in line:
            raise AssertionError(f"compose command is not pinned to the e2e file: {line}")


def test_the_reset_cannot_meet_a_live_sibling_run() -> None:
    holders = [
        (job_id, block["concurrency"].get("cancel-in-progress"))
        for _workflow, job_id, block in all_jobs()
        if isinstance(block.get("concurrency"), dict)
        and block["concurrency"].get("group") == "staging-e2e-sso"
    ]
    assert holders == [("e2e-sso", False)]
    _workflow, _text, block = job("e2e-sso")
    assert block["concurrency"]["group"] == "staging-e2e-sso"
    assert block["concurrency"]["cancel-in-progress"] is False

    outsiders: list[str] = []
    for _workflow, job_id, block in all_jobs():
        if job_id == "e2e-sso":
            continue
        for step in block.get("steps") or []:
            if "docker compose -p e2e" in str(step.get("run") or ""):
                outsiders.append(f"{job_id}:{step.get('name')}")
    assert outsiders == []
