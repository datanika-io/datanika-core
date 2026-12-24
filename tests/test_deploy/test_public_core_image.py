"""The core-only image is published as a second GHCR package (core#1785).

`ghcr.io/datanika-io/datanika-core` stays private: every tag it carries grafts
the closed-source cloud plugin. GHCR visibility is per package, so the public
artifact is a different package, `ghcr.io/datanika-io/datanika`.

The PR job `core-only-image` still builds and probes without pushing. This
module guards the publishing workflow, the private package, the Dockerfile
default, the pinned Compose install, and the README pull paragraph.
"""

from __future__ import annotations

import re
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
WORKFLOWS = ROOT / ".github" / "workflows"
CORE_PUSH = WORKFLOWS / "build-push-core-image.yml"
CLOUD_PUSH = WORKFLOWS / "build-push-image.yml"
DOCKERFILE = ROOT / "Dockerfile"
README = ROOT / "README.md"
COMPOSE_PROD = ROOT / "docker-compose.yml"
COMPOSE_CORE = ROOT / "docker-compose.core.yml"
ANON_PULL = WORKFLOWS / "anon-pull-core-image.yml"
SPEC = ROOT / "docs" / "specs" / "SPEC_RELEASE_VERSIONING.md"

PUBLIC_PACKAGE = "ghcr.io/datanika-io/datanika"
PRIVATE_PACKAGE = "ghcr.io/datanika-io/datanika-core"
# Immutable tag of the current core `dev` image. Not `dev`, not `latest`,
# and not `bcf5751` (an April 2026 commit that shares a digest with `latest`).
PINNED_TAG = "dev-8018326"
PINNED_IMAGE = f"{PUBLIC_PACKAGE}:{PINNED_TAG}"
_FLOATING_TAGS = frozenset({"dev", "latest"})
# `datanika` is a prefix of `datanika-core`, so a bare substring check cannot
# tell the two packages apart. Match the public name only when it is not
# continued by `-core`.
_PUBLIC_PACKAGE_RE = re.compile(re.escape(PUBLIC_PACKAGE) + r"(?!-core)")


def _load(path: Path) -> dict:
    assert path.is_file(), f"{path.relative_to(ROOT)} is missing"
    return yaml.safe_load(path.read_text(encoding="utf-8"))


def _job(workflow: dict, name: str) -> dict:
    jobs = workflow.get("jobs") or {}
    assert name in jobs, f"job {name!r} is missing; found {sorted(jobs)}"
    return jobs[name]


def _build_step(job: dict) -> dict:
    steps = [
        step for step in job.get("steps") or [] if "build-push-action" in str(step.get("uses", ""))
    ]
    assert len(steps) == 1, f"expected one build-push-action step, found {len(steps)}"
    return steps[0]


def _run_text(job: dict) -> str:
    return "\n".join(str(step.get("run") or "") for step in job.get("steps") or [])


# ---------------------------------------------------------------------------------
# Publishing workflow
# ---------------------------------------------------------------------------------


def test_the_core_publish_workflow_exists():
    assert CORE_PUSH.is_file(), (
        "build-push-core-image.yml is missing. The core-only image needs its own "
        "package; adding a tag to datanika-core would publish the cloud plugin "
        "the moment that package became public."
    )


def test_the_core_publish_workflow_builds_the_core_edition():
    job = _job(_load(CORE_PUSH), "build-push-core")
    build = _build_step(job)
    assert "DATANIKA_IMAGE_EDITION=core" in str(build["with"].get("build-args", "")), (
        "the public package must be the core edition, not the Dockerfile default"
    )
    assert build["with"].get("push") is True


def test_the_core_publish_workflow_pushes_only_the_new_package():
    text = CORE_PUSH.read_text(encoding="utf-8")
    body = "\n".join(line for line in text.splitlines() if not line.lstrip().startswith("#"))
    assert _PUBLIC_PACKAGE_RE.search(body), (
        "the core-only publish workflow must name ghcr.io/datanika-io/datanika"
    )
    assert PRIVATE_PACKAGE not in body, (
        "the core-only publish workflow must not name ghcr.io/datanika-io/datanika-core"
    )


def test_the_core_publish_workflow_checks_out_no_cloud_repo():
    job = _job(_load(CORE_PUSH), "build-push-core")
    for step in job.get("steps") or []:
        repository = str((step.get("with") or {}).get("repository", ""))
        assert "datanika-cloud" not in repository, (
            "the core-only publish job must not check out the cloud repo"
        )
    assert "CLOUD_REPO_TOKEN" not in yaml.dump(job)


def test_the_core_publish_workflow_refuses_a_cloud_tree_in_the_context():
    job = _job(_load(CORE_PUSH), "build-push-core")
    reshape = next(step for step in job["steps"] if "Reshape" in str(step.get("name", "")))
    assert "build-context/datanika-cloud" in reshape["run"]
    assert "exit 1" in reshape["run"]


def test_the_core_publish_workflow_probes_the_pushed_image_before_anything_else():
    """The package is private until a later visibility change. Probe the pushed
    bytes, not the locally loaded tag."""
    job = _job(_load(CORE_PUSH), "build-push-core")
    names = [str(step.get("name") or "") for step in job["steps"]]
    push_at = next(i for i, name in enumerate(names) if "Build" in name and "push" in name.lower())
    probe_at = next(i for i, name in enumerate(names) if "Probe" in name)
    assert probe_at > push_at, "the probe must run after the push"
    probe = job["steps"][probe_at]
    run = str(probe.get("run") or "")
    assert "probe_built_image.py" in run
    assert "--edition core" in run
    assert "docker pull" in run
    tags_run = next(str(step.get("run") or "") for step in job["steps"] if step.get("id") == "tags")
    assert _PUBLIC_PACKAGE_RE.search(tags_run), (
        "the probe pulls the tag this workflow just pushed, so Compute tags "
        "must name the public package"
    )
    assert "steps.tags.outputs.probe_tag" in run


def test_the_core_publish_workflow_does_not_change_package_visibility():
    """Making a package public is one-way. The workflow publishes a private
    package and probes it; visibility is a separate, deliberate step."""
    body = "\n".join(
        line
        for line in CORE_PUSH.read_text(encoding="utf-8").splitlines()
        if not line.lstrip().startswith("#")
    ).lower()
    assert "visibility" not in body
    assert "gh api" not in body


def test_the_core_publish_workflow_queues_rather_than_cancelling():
    workflow = _load(CORE_PUSH)
    cancel = workflow.get("concurrency", {}).get("cancel-in-progress")
    assert cancel is False, "a cancelled push can leave a tag half-written; queue this mutation"


def test_the_core_publish_workflow_has_no_paths_filter():
    workflow = _load(CORE_PUSH)
    on = workflow.get("on") or workflow.get(True)
    assert "push" in on
    push = on["push"]
    assert "paths" not in push
    assert "dev" in (push.get("branches") or [])
    assert "master" in (push.get("branches") or [])


def test_the_core_publish_workflow_writes_latest_only_on_master():
    """`latest` on the public package is a master tag. A `dev` push writes
    `:dev` and `:dev-<short-sha>` only. Until the first master publish of
    this package, `latest` is not that master image."""
    job = _job(_load(CORE_PUSH), "build-push-core")
    tags_run = next(str(step.get("run") or "") for step in job["steps"] if step.get("id") == "tags")
    assert 'TAGS="${REPO}:latest,${REPO}:${SHORT_SHA}"' in tags_run
    else_block = tags_run.split("else", 1)[1]
    assert ":latest" not in else_block
    assert ":dev" in else_block
    assert ":dev-${SHORT_SHA}" in else_block


# ---------------------------------------------------------------------------------
# The private package stays private, and stays cloud-only
# ---------------------------------------------------------------------------------


def test_the_cloud_publish_workflow_still_targets_only_the_private_package():
    text = CLOUD_PUSH.read_text(encoding="utf-8")
    body = "\n".join(line for line in text.splitlines() if not line.lstrip().startswith("#"))
    assert f'REPO="{PRIVATE_PACKAGE}"' in body or f"REPO={PRIVATE_PACKAGE}" in body
    assert not _PUBLIC_PACKAGE_RE.search(body), (
        "build-push-image.yml must keep pushing the cloud edition to datanika-core"
    )


def test_the_cloud_publish_workflow_still_passes_no_edition_build_arg():
    job = _job(_load(CLOUD_PUSH), "build-push")
    build = _build_step(job)
    assert "DATANIKA_IMAGE_EDITION" not in str(build.get("with") or {}), (
        "the private package is the cloud edition by Dockerfile default; naming "
        "the arg here is how a later edit flips production to core"
    )


def test_the_dockerfile_default_edition_is_still_cloud():
    text = DOCKERFILE.read_text(encoding="utf-8")
    match = re.search(r"^ARG DATANIKA_IMAGE_EDITION=(\S+)", text, re.M)
    assert match, "Dockerfile lost the edition build arg"
    assert match.group(1) == "cloud"


def test_production_compose_still_names_the_private_package():
    text = COMPOSE_PROD.read_text(encoding="utf-8")
    assert PRIVATE_PACKAGE in text
    assert not re.search(re.escape(PUBLIC_PACKAGE) + r":", text)


# ---------------------------------------------------------------------------------
# Pinned Compose install and README pull paragraph
# ---------------------------------------------------------------------------------


def _compose_core() -> dict:
    assert COMPOSE_CORE.is_file(), "docker-compose.core.yml is missing"
    return yaml.safe_load(COMPOSE_CORE.read_text(encoding="utf-8"))


def _pinned_images(compose: dict) -> set[str]:
    images = set()
    for svc in (compose.get("services") or {}).values():
        image = svc.get("image")
        if image and _PUBLIC_PACKAGE_RE.search(str(image)):
            images.add(str(image))
    return images


def test_the_core_compose_file_pins_an_immutable_public_tag():
    compose = _compose_core()
    images = _pinned_images(compose)
    assert images == {PINNED_IMAGE}, (
        f"every core service must pin {PINNED_IMAGE}, found {sorted(images)}"
    )
    tag = PINNED_IMAGE.rsplit(":", 1)[1]
    assert tag not in _FLOATING_TAGS
    assert tag != "bcf5751"
    for name, svc in compose["services"].items():
        if _PUBLIC_PACKAGE_RE.search(str(svc.get("image") or "")):
            assert "build" not in svc, f"{name} still builds instead of pulling the pinned image"


def test_the_core_compose_file_does_not_name_the_private_package():
    text = COMPOSE_CORE.read_text(encoding="utf-8")
    assert PRIVATE_PACKAGE not in text


def test_the_anon_pull_workflow_pulls_without_logging_in():
    assert ANON_PULL.is_file(), "anon-pull-core-image.yml is missing"
    text = ANON_PULL.read_text(encoding="utf-8")
    body = "\n".join(line for line in text.splitlines() if not line.lstrip().startswith("#"))
    assert "docker/login-action" not in body
    assert "docker login" not in body
    assert "docker pull" in body
    assert "probe_built_image.py" in body
    assert "--edition core" in body
    assert "docker-compose.core.yml" in body
    assert PINNED_IMAGE in COMPOSE_CORE.read_text(encoding="utf-8")
    assert PRIVATE_PACKAGE in body
    workflow = _load(ANON_PULL)
    on = workflow.get("on") or workflow.get(True)
    assert "pull_request" in on
    assert "workflow_dispatch" in on


def test_the_readme_names_the_pinned_public_pull_and_keeps_clone_and_build():
    readme = README.read_text(encoding="utf-8")
    assert f"docker pull {PINNED_IMAGE}" in readme
    assert "docker-compose.core.yml" in readme
    assert "git clone https://github.com/datanika-io/datanika-core.git datanika" in readme
    assert "docker compose up -d --build" in readme
    assert PRIVATE_PACKAGE in readme
    assert "**private**" in readme
    fenced = re.findall(r"```(?:bash|sh)?\n(.*?)```", readme, re.S)
    pull_blocks = [block for block in fenced if re.search(r"^\s*docker pull\b", block, re.M)]
    assert pull_blocks, "the README must give a docker pull command for the public package"
    for block in pull_blocks:
        assert PINNED_IMAGE in block
        assert f"{PUBLIC_PACKAGE}:dev" not in block.replace(PINNED_IMAGE, "")
        assert f"{PUBLIC_PACKAGE}:latest" not in block
        assert PRIVATE_PACKAGE not in block


def test_the_release_spec_names_the_public_package_and_keeps_clone_and_build():
    spec = SPEC.read_text(encoding="utf-8")
    assert PUBLIC_PACKAGE in spec
    assert PINNED_IMAGE in spec
    assert "clone-and-build" in spec or "clone and build" in spec
    assert PRIVATE_PACKAGE in spec
    assert "docker pull ghcr.io/datanika-io/datanika-core" not in spec or (
        "private" in spec.lower()
    )
