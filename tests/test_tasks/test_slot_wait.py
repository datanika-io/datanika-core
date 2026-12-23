"""A run that never receives a concurrency slot must not stay pending (core#1763).

The three run tasks retry for a slot with Celery's one retry counter, and nothing
catches ``MaxRetriesExceededError``. The dependency wait uses that same counter and
does catch it, so a long slot wait can also exhaust the dependency budget.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock, patch

import pytest
from celery.exceptions import Retry
from sqlalchemy import select

from datanika.hooks import off, on
from datanika.models.dependency import Dependency, NodeType
from datanika.models.run import Run, RunStatus
from datanika.models.user import Organization
from datanika.services.dependency_check import DependencyCheckResult
from datanika.services.execution_service import ExecutionService
from datanika.tasks.dependency_helpers import check_deps_or_retry
from datanika.tasks.pipeline_tasks import run_pipeline_task
from datanika.tasks.transformation_tasks import run_transformation_task
from datanika.tasks.upload_tasks import run_upload_task

TASKS = [
    pytest.param(
        run_upload_task,
        "datanika.tasks.upload_tasks.run_upload",
        NodeType.UPLOAD,
        "upload",
        id="upload",
    ),
    pytest.param(
        run_pipeline_task,
        "datanika.tasks.pipeline_tasks.run_pipeline",
        NodeType.PIPELINE,
        "pipeline",
        id="pipeline",
    ),
    pytest.param(
        run_transformation_task,
        "datanika.tasks.transformation_tasks.run_transformation",
        NodeType.TRANSFORMATION,
        "transformation",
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
def slot_world(db_session, monkeypatch):
    monkeypatch.setattr("datanika.db.get_sync_session", lambda: _NoCloseSession(db_session))

    def make(node_type):
        org = Organization(name="Slot", slug=f"slot-{uuid.uuid4().hex[:8]}")
        db_session.add(org)
        db_session.flush()
        run = ExecutionService().create_run(db_session, org.id, node_type, 1)
        return org, run

    return make


def _deny_slot(monkeypatch):
    monkeypatch.setattr("datanika.services.concurrency_service.acquire", lambda org_id: False)
    monkeypatch.setattr("datanika.services.concurrency_service.release", lambda org_id: None)


def _record_failures():
    seen: list[dict] = []

    def handler(**kwargs):
        seen.append(kwargs)

    on("run.failed", handler)
    return seen, handler


@pytest.mark.parametrize(("task", "inner_path", "node_type", "kind"), TASKS)
def test_the_last_slot_attempt_fails_the_run(
    task, inner_path, node_type, kind, slot_world, db_session, monkeypatch
):
    """No slot on the attempt past the budget: the run is failed, once, and the body never runs."""
    org, run = slot_world(node_type)
    _deny_slot(monkeypatch)
    monkeypatch.setattr(inner_path, lambda **kwargs: pytest.fail("the engine ran without a slot"))
    monkeypatch.setattr("datanika.services.concurrency_service.get_max_parallel", lambda org_id: 3)
    seen, handler = _record_failures()
    try:
        # slot_attempts is this wait's own budget. Celery's retry count is not.
        result = task.apply(kwargs={"run_id": run.id, "org_id": org.id, "slot_attempts": 60})
    finally:
        off("run.failed", handler)

    db_session.refresh(run)
    assert run.status == RunStatus.FAILED, result.state
    assert run.finished_at is not None
    assert result.state == "FAILURE"
    assert len(seen) == 1
    assert seen[0]["run_id"] == run.id
    assert run.error_message == (
        "This run did not start: all 3 parallel run slots of this organisation "
        "were busy for 30 minutes. Nothing was read or loaded. "
        "Run it again, or spread the schedules out."
    )


@pytest.mark.parametrize(("task", "inner_path", "node_type", "kind"), TASKS)
def test_a_run_cancelled_while_waiting_for_a_slot_is_not_announced_failed(
    task, inner_path, node_type, kind, slot_world, db_session, monkeypatch
):
    org, run = slot_world(node_type)
    run.status = RunStatus.CANCELLED
    db_session.flush()
    _deny_slot(monkeypatch)
    seen, handler = _record_failures()
    try:
        result = task.apply(kwargs={"run_id": run.id, "org_id": org.id, "slot_attempts": 60})
    finally:
        off("run.failed", handler)

    db_session.refresh(run)
    assert run.status == RunStatus.CANCELLED
    assert seen == []
    assert result.state == "SUCCESS"


def test_slot_exhaustion_keeps_a_cancelled_runs_record(slot_world, db_session, monkeypatch):
    """A cancel during the last attempt must not be rewritten as a slot failure."""
    from datanika.services.execution_service import CANCELLED_BEFORE_START_LOG
    from datanika.tasks.slot_wait import run_when_slot_available

    org, run = slot_world(NodeType.UPLOAD)
    run.status = RunStatus.CANCELLED
    run.logs = CANCELLED_BEFORE_START_LOG
    db_session.flush()
    _deny_slot(monkeypatch)
    seen, handler = _record_failures()
    try:
        run_when_slot_available(
            None,
            kind="upload",
            body=lambda: pytest.fail("the engine ran"),
            run_id=run.id,
            org_id=org.id,
            scheduled=False,
            slot_attempts=60,
            dep_attempts=0,
        )
    finally:
        off("run.failed", handler)

    db_session.refresh(run)
    assert run.status == RunStatus.CANCELLED
    assert run.logs == CANCELLED_BEFORE_START_LOG
    assert run.error_message is None
    assert seen == []


@pytest.mark.parametrize(("task", "inner_path", "node_type", "kind"), TASKS)
def test_the_celery_retry_counter_is_not_the_slot_budget(
    task, inner_path, node_type, kind, slot_world, db_session, monkeypatch
):
    """A high Celery retry count from the other wait must not exhaust this one."""
    org, run = slot_world(node_type)
    calls: list[int] = []

    def acquire(org_id):
        calls.append(org_id)
        return False

    monkeypatch.setattr("datanika.services.concurrency_service.acquire", acquire)
    monkeypatch.setattr("datanika.services.concurrency_service.release", lambda org_id: None)
    monkeypatch.setattr(inner_path, lambda **kwargs: pytest.fail("the engine ran without a slot"))

    # Eager apply follows every retry. A shared Celery cap of 60 would stop on
    # the first call, because this invocation already has retries=60.
    result = task.apply(args=[run.id, org.id], retries=60)

    db_session.refresh(run)
    assert len(calls) == 61
    assert run.status == RunStatus.FAILED
    assert result.state == "FAILURE"
    assert task.max_retries is None


@pytest.mark.parametrize(("task", "inner_path", "node_type", "kind"), TASKS)
def test_a_slot_that_frees_on_a_later_attempt_runs_the_body(
    task, inner_path, node_type, kind, slot_world, db_session, monkeypatch
):
    org, run = slot_world(node_type)
    calls: list[int] = []

    def inner(run_id, org_id):
        calls.append(run_id)

    monkeypatch.setattr("datanika.services.concurrency_service.acquire", lambda org_id: True)
    monkeypatch.setattr("datanika.services.concurrency_service.release", lambda org_id: None)
    monkeypatch.setattr(inner_path, inner)

    result = task.apply(kwargs={"run_id": run.id, "org_id": org.id, "slot_attempts": 7})

    assert result.state == "SUCCESS"
    assert calls == [run.id]


def test_the_exhausted_wait_does_not_hold_a_slot(slot_world, db_session, monkeypatch):
    org, run = slot_world(NodeType.UPLOAD)
    key = f"datanika:concurrency:{org.id}"
    store = {key: "1"}

    class _Redis:
        def get(self, name):
            return store.get(name)

        def incr(self, name):
            store[name] = str(int(store.get(name, "0")) + 1)
            return int(store[name])

        def decr(self, name):
            store[name] = str(int(store.get(name, "0")) - 1)
            return int(store[name])

        def pipeline(self, transaction=False):
            return _Pipe(self)

    class _Pipe:
        def __init__(self, redis):
            self._redis = redis
            self._ops: list[tuple] = []

        def incr(self, name):
            self._ops.append(("incr", name))

        def expire(self, name, seconds):
            self._ops.append(("expire", name))

        def execute(self):
            results = []
            for op in self._ops:
                if op[0] == "incr":
                    results.append(self._redis.incr(op[1]))
                else:
                    results.append(True)
            return results

    monkeypatch.setattr("datanika.services.concurrency_service._redis_client", lambda: _Redis())
    monkeypatch.setattr("datanika.services.concurrency_service.get_max_parallel", lambda org_id: 1)
    monkeypatch.setattr(
        "datanika.tasks.upload_tasks.run_upload",
        lambda **kwargs: pytest.fail("the engine ran without a slot"),
    )

    run_upload_task.apply(kwargs={"run_id": run.id, "org_id": org.id, "slot_attempts": 60})

    assert store[key] == "1"


@pytest.mark.parametrize(("task", "inner_path", "node_type", "kind"), TASKS)
def test_a_slot_retry_does_not_carry_a_finished_dependency_wait(
    task, inner_path, node_type, kind, monkeypatch
):
    """Once the dependency check has returned, the slot delivery starts without its clocks."""
    seen: dict = {}
    monkeypatch.setattr("datanika.tasks.delivery.duplicate_delivery", lambda *_a, **_k: False)
    monkeypatch.setattr(
        "datanika.tasks.dependency_helpers.check_deps_or_retry",
        lambda *_a, **_k: None,
    )
    monkeypatch.setattr(
        "datanika.tasks.slot_wait.run_when_slot_available",
        lambda *_a, **kwargs: seen.update(kwargs),
    )
    moment = datetime(2026, 12, 23, 2, 0, tzinfo=UTC).isoformat()

    task.run(1, 2, True, 0, 0, moment, moment)

    assert seen["dep_unsatisfied_at"] is None
    assert seen["dep_in_progress_at"] is None


def test_a_long_slot_wait_does_not_spend_the_dependency_budget(slot_world, db_session):
    """Sixty slot retries do not end a dependency wait that has only just been seen."""
    org, run = slot_world(NodeType.UPLOAD)
    moment = datetime(2026, 12, 23, 2, 0, tzinfo=UTC)
    task = MagicMock()
    task.request.retries = 60
    task.retry.side_effect = Retry()

    def waiting(*_args, **_kwargs):
        return DependencyCheckResult(
            satisfied=False,
            decision="wait",
            unsatisfied_nodes=["orders"],
            waiting_names=["orders"],
            waiting_until=moment + timedelta(minutes=60),
            deadline=moment + timedelta(minutes=60),
            first_unsatisfied_at=moment,
            first_in_progress_at=moment,
        )

    with (
        patch("datanika.tasks.dependency_helpers.check_upstream_dependencies", waiting),
        pytest.raises(Retry),
    ):
        check_deps_or_retry(task, run.id, org.id, NodeType.UPLOAD, session=db_session, now=moment)

    db_session.refresh(run)
    assert run.status == RunStatus.PENDING
    assert task.retry.call_args.kwargs["max_retries"] == 61
    assert task.retry.call_args.kwargs["countdown"] == 60


def test_after_the_slot_failure_the_next_upstream_success_starts_the_node(db_session, monkeypatch):
    monkeypatch.setattr("datanika.db.get_sync_session", lambda: _NoCloseSession(db_session))
    _deny_slot(monkeypatch)
    org = Organization(name="After", slug=f"after-{uuid.uuid4().hex[:8]}")
    db_session.add(org)
    db_session.flush()
    db_session.add(
        Dependency(
            org_id=org.id,
            upstream_type=NodeType.UPLOAD,
            upstream_id=1,
            downstream_type=NodeType.TRANSFORMATION,
            downstream_id=7,
        )
    )
    stuck = ExecutionService().create_run(db_session, org.id, NodeType.TRANSFORMATION, 7)
    db_session.flush()

    run_transformation_task.apply(
        kwargs={"run_id": stuck.id, "org_id": org.id, "slot_attempts": 60}
    )
    db_session.refresh(stuck)
    assert stuck.status == RunStatus.FAILED

    with patch("datanika.tasks.transformation_tasks.run_transformation_task.delay") as delay:
        upload = ExecutionService().create_run(db_session, org.id, NodeType.UPLOAD, 1)
        ExecutionService().complete_run(db_session, org.id, upload.id, rows_loaded=1, logs="ok")
        db_session.commit()

    rows = list(
        db_session.execute(
            select(Run)
            .where(
                Run.org_id == org.id,
                Run.target_type == NodeType.TRANSFORMATION,
                Run.target_id == 7,
            )
            .order_by(Run.id)
        )
        .scalars()
        .all()
    )
    assert [row.status for row in rows] == [RunStatus.FAILED, RunStatus.PENDING]
    delay.assert_called_once()
