"""One delivery claims a pending run. A second delivery changes nothing (core#1764).

The broker test that recorded two executions of one in-flight task is
``scripts/redis_redelivery_probe.py``. These tests are the claim that
delivery has to lose.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta

import pytest
from cryptography.fernet import Fernet

from datanika.models.connection import ConnectionType
from datanika.models.dependency import NodeType
from datanika.models.run import NON_TERMINAL_RUN_STATUSES, RunStatus
from datanika.models.user import Organization
from datanika.services.connection_service import ConnectionService
from datanika.services.encryption import EncryptionService
from datanika.services.execution_service import ExecutionService
from datanika.services.upload_service import UploadService
from tests.factories import make_org_admin

WORKER_STOPPED = (
    "This run stopped because its worker stopped sending a heartbeat. "
    "Rows already written are still in the destination. "
    "Nothing was restarted automatically."
)


@pytest.fixture
def svc():
    return ExecutionService()


@pytest.fixture
def org(db_session):
    org = Organization(name="Claim", slug=f"claim-{uuid.uuid4().hex[:8]}")
    db_session.add(org)
    db_session.flush()
    return org


@pytest.fixture
def upload(db_session, org):
    encryption = EncryptionService(Fernet.generate_key().decode())
    conn_svc = ConnectionService(encryption)
    actor = make_org_admin(db_session, org.id)
    src = conn_svc.create_connection(
        db_session, org.id, "S", ConnectionType.POSTGRES, {"host": "src"}, actor_user_id=actor
    )
    dst = conn_svc.create_connection(
        db_session,
        org.id,
        "D",
        ConnectionType.BIGQUERY,
        {"project": "p", "dataset": "d"},
        actor_user_id=actor,
    )
    return UploadService(conn_svc).create_upload(
        db_session, org.id, "claim pipe", "desc", src.id, dst.id, {}, actor_user_id=actor
    )


def test_a_second_start_does_not_claim_a_running_run(svc, db_session, org):
    run = svc.create_run(db_session, org.id, NodeType.UPLOAD, 1)
    first = svc.start_run(db_session, org.id, run.id)
    assert first is not None
    started_at = first.started_at
    assert first.status == RunStatus.RUNNING

    second = svc.start_run(db_session, org.id, run.id)

    db_session.refresh(run)
    assert second is None
    assert run.status == RunStatus.RUNNING
    assert run.started_at == started_at
    assert run.finished_at is None


@pytest.mark.parametrize("status", [RunStatus.SUCCESS, RunStatus.FAILED])
def test_a_second_start_does_not_revive_a_finished_run(svc, db_session, org, status):
    run = svc.create_run(db_session, org.id, NodeType.UPLOAD, 1)
    run.status = status
    db_session.flush()

    second = svc.start_run(db_session, org.id, run.id)

    db_session.refresh(run)
    assert second is None
    assert run.status == status
    assert run.started_at is None


def test_a_pending_run_still_starts(svc, db_session, org):
    """A slot or dependency retry leaves the row pending, and that row can still start."""
    run = svc.create_run(db_session, org.id, NodeType.UPLOAD, 1)
    assert run.status == RunStatus.PENDING
    started = svc.start_run(db_session, org.id, run.id)
    assert started is not None
    assert started.status == RunStatus.RUNNING
    assert started.heartbeat_at is not None


def test_the_same_incremental_run_delivered_again_does_not_restart(svc, db_session, org, upload):
    run = svc.create_run(db_session, org.id, NodeType.UPLOAD, upload.id)
    assert svc.start_exclusive_upload_run(db_session, org.id, run.id, upload.id).proceed is True
    db_session.refresh(run)
    started_at = run.started_at
    assert run.status == RunStatus.RUNNING

    again = svc.start_exclusive_upload_run(db_session, org.id, run.id, upload.id)

    db_session.refresh(run)
    assert not isinstance(again, int)
    assert run.status == RunStatus.RUNNING
    assert run.started_at == started_at
    assert run.heartbeat_at is not None


def test_a_stopped_heartbeat_fails_the_run_and_the_node_can_start_again(svc, db_session, org):
    from datanika.services.downstream_starter import _non_terminal_run_id
    from datanika.services.maintenance_service import reap_runs_whose_heartbeat_stopped

    run = svc.create_run(db_session, org.id, NodeType.TRANSFORMATION, 41)
    svc.start_run(db_session, org.id, run.id)
    run.heartbeat_at = datetime.now(UTC) - timedelta(minutes=10)
    db_session.flush()

    reaped = reap_runs_whose_heartbeat_stopped(db_session)

    db_session.refresh(run)
    assert reaped == 1
    assert run.status == RunStatus.FAILED
    assert run.error_message == WORKER_STOPPED
    assert run.status not in NON_TERMINAL_RUN_STATUSES
    assert _non_terminal_run_id(db_session, org.id, NodeType.TRANSFORMATION, 41) is None
    nxt = svc.create_run(db_session, org.id, NodeType.TRANSFORMATION, 41)
    assert svc.start_run(db_session, org.id, nxt.id).status == RunStatus.RUNNING


def test_a_finish_landing_after_the_sweep_reads_is_not_overwritten(
    svc, db_session, org, monkeypatch
):
    """The sweep's later write must not fail a run that reached success in the gap."""
    from sqlalchemy import event

    from datanika.services.maintenance_service import reap_runs_whose_heartbeat_stopped

    run = svc.create_run(db_session, org.id, NodeType.PIPELINE, 11)
    svc.start_run(db_session, org.id, run.id)
    run.heartbeat_at = datetime.now(UTC) - timedelta(minutes=10)
    db_session.flush()
    announced: list[str] = []
    finished = {"done": False}

    def worker_finishes(conn, cursor, statement, parameters, context, executemany):
        if finished["done"]:
            return
        text = statement.lstrip().lower()
        if "heartbeat_at" not in text or not text.startswith("select"):
            return
        finished["done"] = True
        run.status = RunStatus.SUCCESS
        run.rows_loaded = 4
        run.logs = "loaded"
        db_session.flush()

    monkeypatch.setattr("datanika.hooks.announce", lambda event, **_kwargs: announced.append(event))
    event.listen(db_session.connection(), "after_cursor_execute", worker_finishes)
    try:
        reaped = reap_runs_whose_heartbeat_stopped(db_session)
    finally:
        event.remove(db_session.connection(), "after_cursor_execute", worker_finishes)

    db_session.refresh(run)
    assert finished["done"] is True
    assert reaped == 0
    assert run.status == RunStatus.SUCCESS
    assert run.rows_loaded == 4
    assert "run.failed" not in announced


def test_a_live_heartbeat_is_not_swept_including_after_a_touch(svc, db_session, org):
    from datanika.services.maintenance_service import reap_runs_whose_heartbeat_stopped

    run = svc.create_run(db_session, org.id, NodeType.PIPELINE, 7)
    svc.start_run(db_session, org.id, run.id)
    run.heartbeat_at = datetime.now(UTC) - timedelta(minutes=10)
    db_session.flush()
    svc.touch_heartbeat(db_session, org.id, run.id)
    db_session.refresh(run)
    # SQLite returns a naive timestamp. Postgres keeps the timezone.
    seen = run.heartbeat_at
    assert seen is not None
    if seen.tzinfo is None:
        seen = seen.replace(tzinfo=UTC)
    assert seen > datetime.now(UTC) - timedelta(minutes=1)

    assert reap_runs_whose_heartbeat_stopped(db_session) == 0
    db_session.refresh(run)
    assert run.status == RunStatus.RUNNING


def test_a_worker_cannot_overwrite_a_swept_failure(svc, db_session, org, monkeypatch):
    """The sweep already announced the failure. A late worker must leave that row."""
    from datanika.services.maintenance_service import reap_runs_whose_heartbeat_stopped

    run = svc.create_run(db_session, org.id, NodeType.UPLOAD, 9)
    svc.start_run(db_session, org.id, run.id)
    run.heartbeat_at = datetime.now(UTC) - timedelta(minutes=10)
    run.rows_loaded = 2
    run.logs = "partial"
    db_session.flush()
    announced: list[str] = []
    monkeypatch.setattr("datanika.hooks.announce", lambda event, **_kwargs: announced.append(event))

    assert reap_runs_whose_heartbeat_stopped(db_session) == 1
    svc.complete_run(db_session, org.id, run.id, rows_loaded=9, logs="late success")
    svc.fail_run(db_session, org.id, run.id, error_message="late fail", logs="late trace")

    db_session.refresh(run)
    assert run.status == RunStatus.FAILED
    assert run.error_message == WORKER_STOPPED
    assert run.logs == WORKER_STOPPED
    assert run.rows_loaded == 2
    assert announced == ["run.failed"]


def test_a_pending_run_can_still_be_failed(svc, db_session, org):
    """Slot exhaustion and an exclusive-upload refusal fail a run that never started."""
    run = svc.create_run(db_session, org.id, NodeType.UPLOAD, 9)
    failed = svc.fail_run(db_session, org.id, run.id, error_message="slots", logs="slots")
    assert failed is not None
    assert failed.status == RunStatus.FAILED
    assert failed.error_message == "slots"


def test_a_null_heartbeat_is_never_swept(svc, db_session, org):
    """NULL means started by code that does not write a heartbeat."""
    from datanika.services.maintenance_service import reap_runs_whose_heartbeat_stopped

    run = svc.create_run(db_session, org.id, NodeType.UPLOAD, 3)
    run.status = RunStatus.RUNNING
    run.started_at = datetime.now(UTC) - timedelta(hours=5)
    run.heartbeat_at = None
    db_session.flush()

    assert reap_runs_whose_heartbeat_stopped(db_session) == 0
    db_session.refresh(run)
    assert run.status == RunStatus.RUNNING
