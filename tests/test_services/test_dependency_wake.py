"""core#1765 Part C — wake a waiting run when its upstream ends, and sweep lost wakes.

The waiting state stays on the nullable dependency-wait columns. There is no
new ``RunStatus``. The event is for speed. The sweep is for correctness.
"""

from __future__ import annotations

import contextlib
from datetime import UTC, datetime, timedelta
from unittest.mock import patch

import pytest
from sqlalchemy import select

from datanika.models.dependency import Dependency, NodeType
from datanika.models.run import Run, RunStatus
from datanika.models.schedule import Schedule
from datanika.models.user import MemberRole, Membership, Organization
from datanika.services.execution_service import ExecutionService
from datanika.services.maintenance_service import reap_stuck_cancelling_runs
from tests.factories import make_user

_STATUSES_BEFORE = {
    "pending",
    "running",
    "cancelling",
    "success",
    "failed",
    "cancelled",
}


@pytest.fixture
def org(db_session):
    row = Organization(name="Wake", slug="dep-wake")
    db_session.add(row)
    db_session.flush()
    return row


@pytest.fixture
def actor(db_session, org):
    user = make_user(db_session, email=f"wake-{org.id}@test.io", password_hash="x")
    db_session.add(Membership(user_id=user.id, org_id=org.id, role=MemberRole.EDITOR))
    db_session.flush()
    return user


@pytest.fixture
def dispatched():
    with (
        patch("datanika.tasks.upload_tasks.run_upload_task.delay") as upload,
        patch(
            "datanika.tasks.transformation_tasks.run_transformation_task.delay"
        ) as transformation,
        patch("datanika.tasks.pipeline_tasks.run_pipeline_task.delay") as pipeline,
    ):
        yield {
            "upload": upload,
            "transformation": transformation,
            "pipeline": pipeline,
        }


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


def _schedule_model(session, org_id):
    session.add(
        Schedule(
            org_id=org_id,
            target_type=NodeType.TRANSFORMATION,
            target_id=7,
            cron_expression="0 * * * *",
            is_active=True,
        )
    )
    session.flush()


def _waiting_model_run(session, org_id) -> Run:
    run = ExecutionService().create_run(session, org_id, NodeType.TRANSFORMATION, 7)
    run.dep_waiting_for = '["orders"]'
    run.dep_waiting_until = datetime.now(UTC) + timedelta(minutes=60)
    run.dep_unsatisfied_at = datetime.now(UTC)
    run.dep_in_progress_at = datetime.now(UTC)
    session.flush()
    return run


def _upload_run(session, org_id, status=RunStatus.RUNNING) -> Run:
    run = ExecutionService().create_run(session, org_id, NodeType.UPLOAD, 1)
    run.status = status
    if status == RunStatus.RUNNING:
        run.started_at = datetime.now(UTC)
    session.flush()
    return run


def test_run_status_gains_no_waiting_value():
    assert {item.value for item in RunStatus} == _STATUSES_BEFORE


def test_upstream_success_wakes_a_waiting_scheduled_run(db_session, org, dispatched):
    _edge(db_session, org.id)
    _schedule_model(db_session, org.id)
    waiting = _waiting_model_run(db_session, org.id)
    upload = _upload_run(db_session, org.id)
    dispatched["transformation"].reset_mock()

    ExecutionService().complete_run(db_session, org.id, upload.id, rows_loaded=1, logs="ok")
    db_session.commit()

    dispatched["transformation"].assert_called_with(
        run_id=waiting.id, org_id=org.id, scheduled=True
    )
    db_session.refresh(waiting)
    assert waiting.status == RunStatus.PENDING
    assert waiting.dep_waiting_for == '["orders"]'


def test_cancel_of_a_pending_upstream_wakes_the_waiting_run(db_session, org, actor, dispatched):
    _edge(db_session, org.id)
    _schedule_model(db_session, org.id)
    waiting = _waiting_model_run(db_session, org.id)
    upload = _upload_run(db_session, org.id, status=RunStatus.PENDING)
    dispatched["transformation"].reset_mock()

    ExecutionService().cancel_run(db_session, org.id, upload.id, actor_user_id=actor.id)
    db_session.commit()

    db_session.refresh(upload)
    assert upload.status == RunStatus.CANCELLED
    dispatched["transformation"].assert_called_with(
        run_id=waiting.id, org_id=org.id, scheduled=True
    )


def test_reaping_a_stuck_cancel_wakes_the_waiting_run(db_session, org, dispatched):
    _edge(db_session, org.id)
    _schedule_model(db_session, org.id)
    waiting = _waiting_model_run(db_session, org.id)
    upload = _upload_run(db_session, org.id, status=RunStatus.CANCELLING)
    upload.updated_at = datetime.now(UTC) - timedelta(minutes=30)
    db_session.flush()
    dispatched["transformation"].reset_mock()

    assert reap_stuck_cancelling_runs(db_session) == 1
    db_session.commit()

    dispatched["transformation"].assert_called_with(
        run_id=waiting.id, org_id=org.id, scheduled=True
    )


def test_a_lost_wakeup_is_recovered_by_the_sweep(db_session, org, dispatched):
    from datanika.services.dependency_wake import sweep_dependency_waits

    _edge(db_session, org.id)
    _schedule_model(db_session, org.id)
    waiting = _waiting_model_run(db_session, org.id)
    dispatched["transformation"].reset_mock()

    recovered = sweep_dependency_waits(db_session)
    db_session.commit()

    assert recovered == 1
    dispatched["transformation"].assert_called_with(
        run_id=waiting.id, org_id=org.id, scheduled=True
    )


def test_a_wakeup_and_the_sweep_together_start_one_run(db_session, org, dispatched):
    from datanika.services.dependency_wake import sweep_dependency_waits

    _edge(db_session, org.id)
    _schedule_model(db_session, org.id)
    waiting = _waiting_model_run(db_session, org.id)
    upload = _upload_run(db_session, org.id)
    dispatched["transformation"].reset_mock()

    ExecutionService().complete_run(db_session, org.id, upload.id, rows_loaded=1, logs="ok")
    sweep_dependency_waits(db_session)
    db_session.commit()

    assert dispatched["transformation"].call_count >= 1
    claimed = ExecutionService().start_run(db_session, org.id, waiting.id)
    again = ExecutionService().start_run(db_session, org.id, waiting.id)
    assert claimed is not None
    assert claimed.status == RunStatus.RUNNING
    assert again is None
    live = list(
        db_session.execute(
            select(Run).where(
                Run.org_id == org.id,
                Run.target_type == NodeType.TRANSFORMATION,
                Run.target_id == 7,
                Run.status == RunStatus.RUNNING,
            )
        )
        .scalars()
        .all()
    )
    assert len(live) == 1


def test_a_worker_restart_during_the_wait_loses_nothing(db_session, org, dispatched):
    from datanika.services.dependency_wake import sweep_dependency_waits

    _edge(db_session, org.id)
    _schedule_model(db_session, org.id)
    waiting = _waiting_model_run(db_session, org.id)
    clocks = (
        waiting.dep_unsatisfied_at,
        waiting.dep_in_progress_at,
        waiting.dep_waiting_for,
        waiting.dep_waiting_until,
    )
    db_session.commit()
    db_session.expire_all()

    reloaded = db_session.get(Run, waiting.id)
    # SQLite drops tzinfo on reload. The clocks themselves must still be there.
    assert reloaded.dep_unsatisfied_at is not None
    assert reloaded.dep_in_progress_at is not None
    assert reloaded.dep_waiting_until is not None
    assert reloaded.dep_waiting_for == clocks[2]
    assert reloaded.dep_unsatisfied_at.replace(tzinfo=None) == clocks[0].replace(tzinfo=None)
    assert reloaded.dep_in_progress_at.replace(tzinfo=None) == clocks[1].replace(tzinfo=None)
    assert reloaded.dep_waiting_until.replace(tzinfo=None) == clocks[3].replace(tzinfo=None)
    dispatched["transformation"].reset_mock()
    assert sweep_dependency_waits(db_session) == 1
    db_session.commit()
    dispatched["transformation"].assert_called_with(
        run_id=waiting.id, org_id=org.id, scheduled=True
    )
    db_session.refresh(reloaded)
    assert reloaded.status == RunStatus.PENDING
    assert reloaded.dep_waiting_for == clocks[2]


def _model_runs(session, org_id):
    return list(
        session.execute(
            select(Run)
            .where(
                Run.org_id == org_id,
                Run.target_type == NodeType.TRANSFORMATION,
                Run.target_id == 7,
                Run.deleted_at.is_(None),
            )
            .order_by(Run.id)
        )
        .scalars()
        .all()
    )


def test_a_pending_cancel_does_not_start_the_downstream_twice(db_session, org, actor, dispatched):
    """The queued task later confirms the cancel through complete_run. That
    second terminal notice must not start the unscheduled downstream again."""
    _edge(db_session, org.id)
    upload = _upload_run(db_session, org.id, status=RunStatus.PENDING)
    dispatched["transformation"].reset_mock()

    ExecutionService().cancel_run(db_session, org.id, upload.id, actor_user_id=actor.id)
    db_session.commit()

    started = _model_runs(db_session, org.id)
    assert len(started) == 1
    ExecutionService().complete_run(db_session, org.id, started[0].id, rows_loaded=1, logs="ok")
    db_session.commit()

    ExecutionService().complete_run(
        db_session, org.id, upload.id, rows_loaded=0, logs="cancelled before start"
    )
    db_session.commit()

    assert len(_model_runs(db_session, org.id)) == 1


def test_a_reaped_cancel_does_not_start_the_downstream_twice(db_session, org, dispatched):
    _edge(db_session, org.id)
    upload = _upload_run(db_session, org.id, status=RunStatus.CANCELLING)
    upload.updated_at = datetime.now(UTC) - timedelta(minutes=30)
    db_session.flush()
    dispatched["transformation"].reset_mock()

    assert reap_stuck_cancelling_runs(db_session) == 1
    db_session.commit()

    started = _model_runs(db_session, org.id)
    assert len(started) == 1
    ExecutionService().complete_run(db_session, org.id, started[0].id, rows_loaded=1, logs="ok")
    db_session.commit()

    ExecutionService().fail_run(db_session, org.id, upload.id, error_message="late", logs="late")
    db_session.commit()

    assert len(_model_runs(db_session, org.id)) == 1


def test_a_late_dependency_fail_does_not_overwrite_a_started_run(
    db_session, org, dispatched, monkeypatch
):
    """A check that decided fail while the row was pending must not fail it
    after a wake already claimed the run."""
    from celery.exceptions import MaxRetriesExceededError

    from datanika.services.dependency_check import DependencyCheckResult
    from datanika.tasks.dependency_helpers import check_deps_or_retry

    waiting = _waiting_model_run(db_session, org.id)

    def _fail_after_start(*_args, **_kwargs):
        ExecutionService().start_run(db_session, org.id, waiting.id)
        return DependencyCheckResult(
            satisfied=False,
            decision="fail",
            fail_kind="cancelled",
            fail_name="orders",
            fail_run_id=1,
        )

    monkeypatch.setattr(
        "datanika.tasks.dependency_helpers.check_upstream_dependencies",
        _fail_after_start,
    )
    with contextlib.suppress(MaxRetriesExceededError):
        check_deps_or_retry(
            dispatched["transformation"],
            waiting.id,
            org.id,
            NodeType.TRANSFORMATION,
            session=db_session,
        )

    db_session.refresh(waiting)
    assert waiting.status == RunStatus.RUNNING


def test_the_sweep_is_on_the_beat_schedule():
    from datanika.tasks.celery_app import celery_app

    entries = celery_app.conf.beat_schedule
    names = {entry["task"] for entry in entries.values()}
    assert "datanika.sweep_dependency_waits" in names
    sweep = next(
        entry for entry in entries.values() if entry["task"] == "datanika.sweep_dependency_waits"
    )
    assert 60 < float(sweep["schedule"]) <= 300
