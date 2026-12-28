"""A late delivery of a run failed for a lost queue message does not start the engine."""

from __future__ import annotations

import uuid

from datanika.models.dependency import NodeType
from datanika.models.run import RunStatus
from datanika.models.user import Organization
from datanika.services.execution_service import ExecutionService
from datanika.tasks.upload_tasks import run_upload_task


class _NoCloseSession:
    def __init__(self, session):
        self._session = session

    def close(self):
        pass

    def __getattr__(self, name):
        return getattr(self._session, name)


def test_a_late_delivery_of_a_lost_message_run_does_not_start_the_engine(db_session, monkeypatch):
    from datanika.services.pending_queue_sweep import QUEUE_MESSAGE_LOST

    monkeypatch.setattr("datanika.db.get_sync_session", lambda: _NoCloseSession(db_session))
    org = Organization(name="Late", slug=f"late-{uuid.uuid4().hex[:8]}")
    db_session.add(org)
    db_session.flush()
    svc = ExecutionService()
    run = svc.create_run(db_session, org.id, NodeType.UPLOAD, 1)
    svc.fail_run(
        db_session,
        org.id,
        run.id,
        error_message=QUEUE_MESSAGE_LOST,
        logs=QUEUE_MESSAGE_LOST,
        require_pending=True,
    )
    started: list[int] = []
    monkeypatch.setattr(
        "datanika.tasks.slot_wait.run_when_slot_available",
        lambda *a, **k: started.append(1),
    )

    run_upload_task.run(run_id=run.id, org_id=org.id)

    db_session.refresh(run)
    assert started == []
    assert run.status == RunStatus.FAILED
    assert run.error_message == QUEUE_MESSAGE_LOST
    assert run.started_at is None
