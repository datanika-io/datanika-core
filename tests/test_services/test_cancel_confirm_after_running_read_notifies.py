"""A cancel that lands after complete_run reads RUNNING must still notify (core#1819).

``complete_run`` and ``fail_run`` read the prior status, then settle. A cancel
that commits after that read leaves the prior status ``RUNNING``. The settle
then confirms ``CANCELLED``. A running cancel does not announce the terminal
state itself, so the worker confirmation is the first notice.
"""

from __future__ import annotations

from unittest.mock import patch

import pytest
from sqlalchemy import select

from datanika.models.dependency import Dependency, NodeType
from datanika.models.run import Run, RunStatus
from datanika.models.user import MemberRole, Membership, Organization
from datanika.services import execution_service as execution_service_module
from datanika.services.execution_service import ExecutionService
from tests.factories import make_user


@pytest.fixture
def org_and_actor(db_session):
    org = Organization(name="Acme", slug="acme-1819")
    db_session.add(org)
    db_session.flush()
    actor = make_user(db_session, email=f"e-{org.id}@test.io", password_hash="x")
    db_session.add(Membership(user_id=actor.id, org_id=org.id, role=MemberRole.EDITOR))
    db_session.flush()
    return org, actor.id


@pytest.fixture
def dispatched():
    with (
        patch("datanika.tasks.upload_tasks.run_upload_task.delay"),
        patch("datanika.tasks.transformation_tasks.run_transformation_task.delay"),
        patch("datanika.tasks.pipeline_tasks.run_pipeline_task.delay"),
    ):
        yield


def _edge(session, org_id):
    session.add(
        Dependency(
            org_id=org_id,
            upstream_type=NodeType.UPLOAD,
            upstream_id=1,
            downstream_type=NodeType.TRANSFORMATION,
            downstream_id=7,
        )
    )
    session.flush()


def _downstream_runs(session, org_id):
    return list(
        session.execute(
            select(Run).where(
                Run.org_id == org_id,
                Run.target_type == NodeType.TRANSFORMATION,
                Run.target_id == 7,
            )
        )
        .scalars()
        .all()
    )


def _running_upload(session, org_id):
    run = ExecutionService().create_run(session, org_id, NodeType.UPLOAD, 1)
    started = ExecutionService().start_run(session, org_id, run.id)
    assert started is not None
    assert started.status == RunStatus.RUNNING
    return started


def _cancel_after_running_read(monkeypatch, org_id, actor_id):
    real_db_status = execution_service_module._db_status
    raced = {"done": False}

    def racing_status(session, read_org_id, run_id):
        status = real_db_status(session, read_org_id, run_id)
        if not raced["done"] and status == RunStatus.RUNNING:
            raced["done"] = True
            ExecutionService().cancel_run(session, org_id, run_id, actor_user_id=actor_id)
            return RunStatus.RUNNING
        return status

    monkeypatch.setattr(execution_service_module, "_db_status", racing_status)
    return raced


def test_complete_run_still_notifies_when_cancel_was_already_recorded(
    db_session, org_and_actor, dispatched
):
    org, actor_id = org_and_actor
    _edge(db_session, org.id)
    run = _running_upload(db_session, org.id)
    ExecutionService().cancel_run(db_session, org.id, run.id, actor_user_id=actor_id)

    ExecutionService().complete_run(db_session, org.id, run.id, rows_loaded=1, logs="ok")
    db_session.refresh(run)

    assert run.status == RunStatus.CANCELLED
    started = _downstream_runs(db_session, org.id)
    assert len(started) == 1, (
        "cancel confirmation skipped the downstream notice after the prior read saw CANCELLING"
    )


def test_complete_run_notifies_when_cancel_lands_after_the_running_read(
    db_session, org_and_actor, dispatched, monkeypatch
):
    org, actor_id = org_and_actor
    _edge(db_session, org.id)
    run = _running_upload(db_session, org.id)
    raced = _cancel_after_running_read(monkeypatch, org.id, actor_id)

    ExecutionService().complete_run(db_session, org.id, run.id, rows_loaded=1, logs="ok")
    db_session.refresh(run)

    assert raced["done"] is True
    assert run.status == RunStatus.CANCELLED
    started = _downstream_runs(db_session, org.id)
    assert len(started) == 1, (
        "cancel confirmation skipped the downstream notice after the prior read saw RUNNING"
    )


def test_fail_run_notifies_when_cancel_lands_after_the_running_read(
    db_session, org_and_actor, dispatched, monkeypatch
):
    org, actor_id = org_and_actor
    _edge(db_session, org.id)
    run = _running_upload(db_session, org.id)
    raced = _cancel_after_running_read(monkeypatch, org.id, actor_id)

    ExecutionService().fail_run(db_session, org.id, run.id, error_message="boom", logs="log")
    db_session.refresh(run)

    assert raced["done"] is True
    assert run.status == RunStatus.CANCELLED
    started = _downstream_runs(db_session, org.id)
    assert len(started) == 1, (
        "cancel confirmation skipped the downstream notice after the prior read saw RUNNING"
    )
