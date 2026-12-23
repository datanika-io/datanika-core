"""A second delivery must not start the engine or fail the run the first one owns (core#1764).

Uploads (full, incremental and ELT), transformations and pipelines share this
gate. The mode branch in ``run_upload`` is after the claim, so one upload
body covers all three modes: a delivery that does not own the claim returns
before it.
"""

from __future__ import annotations

import logging
import uuid

import pytest

from datanika.models.dependency import NodeType
from datanika.models.run import RunStatus
from datanika.models.user import Organization
from datanika.services.execution_service import ExecutionService
from datanika.tasks.pipeline_tasks import run_pipeline, run_pipeline_task
from datanika.tasks.transformation_tasks import run_transformation, run_transformation_task
from datanika.tasks.upload_tasks import run_upload, run_upload_task

BODIES = [
    pytest.param(run_upload, run_upload_task, NodeType.UPLOAD, id="upload"),
    pytest.param(run_pipeline, run_pipeline_task, NodeType.PIPELINE, id="pipeline"),
    pytest.param(
        run_transformation,
        run_transformation_task,
        NodeType.TRANSFORMATION,
        id="transformation",
    ),
]


class _NoCloseSession:
    def __init__(self, session):
        self._session = session

    def close(self):
        pass

    def __getattr__(self, name):
        return getattr(self._session, name)


@pytest.fixture
def world(db_session, monkeypatch):
    monkeypatch.setattr("datanika.db.get_sync_session", lambda: _NoCloseSession(db_session))

    def make(node_type, status):
        org = Organization(name="Redelivery", slug=f"re-{uuid.uuid4().hex[:8]}")
        db_session.add(org)
        db_session.flush()
        svc = ExecutionService()
        run = svc.create_run(db_session, org.id, node_type, 1)
        if status == RunStatus.PENDING:
            return org, run
        if status == RunStatus.RUNNING:
            svc.start_run(db_session, org.id, run.id)
            return org, run
        run.status = status
        db_session.flush()
        return org, run

    return make


@pytest.mark.parametrize(("body", "task", "node_type"), BODIES)
@pytest.mark.parametrize(
    "status",
    [RunStatus.RUNNING, RunStatus.SUCCESS, RunStatus.FAILED],
)
def test_a_second_delivery_does_not_start_or_fail_the_run(
    body, task, node_type, status, world, db_session, monkeypatch, caplog
):
    org, run = world(node_type, status)
    started_at = run.started_at
    finished_at = run.finished_at
    emitted: list[str] = []

    def refuse(*_args, **_kwargs):
        emitted.append("run.before_execute")
        ExecutionService().fail_run(
            db_session, org.id, run.id, error_message="refused", logs="refused"
        )

    monkeypatch.setattr("datanika.hooks.emit", refuse)
    monkeypatch.setattr(
        "datanika.services.concurrency_service.acquire",
        lambda org_id: False,
    )
    with caplog.at_level(logging.INFO):
        result = task.apply(
            kwargs={"run_id": run.id, "org_id": org.id, "scheduled": True, "slot_attempts": 60}
        )
        body(run.id, org.id, session=db_session)

    db_session.refresh(run)
    assert result.state == "SUCCESS"
    assert emitted == []
    assert run.status == status
    assert run.started_at == started_at
    assert run.finished_at == finished_at
    assert run.error_message is None
    assert "does nothing" in caplog.text


def test_a_queued_cancel_is_recorded_when_only_the_task_runs(world, db_session):
    """The task used to acknowledge a cancel and skip the preflight record."""
    org, run = world(NodeType.UPLOAD, RunStatus.CANCELLED)
    result = run_upload_task.apply(
        kwargs={"run_id": run.id, "org_id": org.id, "scheduled": True, "slot_attempts": 60}
    )
    db_session.refresh(run)
    assert result.state == "SUCCESS"
    assert run.status == RunStatus.CANCELLED
    assert run.rows_loaded == 0
    assert run.started_at is None
    assert "before it started" in (run.logs or "")
    assert run.error_message is None


def test_a_cancel_landing_after_the_preflight_check_is_recorded(world, db_session, monkeypatch):
    from datanika.tasks import upload_tasks

    org, run = world(NodeType.UPLOAD, RunStatus.PENDING)
    real = upload_tasks.execution_service.skip_if_cancelled

    def cancel_once(session, org_id, run_id):
        run.status = RunStatus.CANCELLED
        session.flush()
        monkeypatch.setattr(upload_tasks.execution_service, "skip_if_cancelled", real)
        return False

    monkeypatch.setattr(upload_tasks.execution_service, "skip_if_cancelled", cancel_once)
    run_upload(run.id, org.id, session=db_session)
    db_session.refresh(run)
    assert run.status == RunStatus.CANCELLED
    assert run.rows_loaded == 0
    assert "before it started" in (run.logs or "")
    assert run.started_at is None


def test_a_pending_run_still_reaches_the_body(world, db_session, monkeypatch):
    org, run = world(NodeType.UPLOAD, RunStatus.PENDING)
    called: list[int] = []
    monkeypatch.setattr(
        "datanika.tasks.upload_tasks.run_upload",
        lambda **kwargs: called.append(kwargs["run_id"]),
    )
    monkeypatch.setattr("datanika.services.concurrency_service.acquire", lambda org_id: True)
    monkeypatch.setattr("datanika.services.concurrency_service.release", lambda org_id: None)
    monkeypatch.setattr("datanika.tasks.run_outcome.raise_if_run_failed", lambda *args: None)
    run_upload_task.apply(kwargs={"run_id": run.id, "org_id": org.id})
    assert called == [run.id]
