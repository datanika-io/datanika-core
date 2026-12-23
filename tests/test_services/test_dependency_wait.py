"""The wait in SPEC_DBT_PROJECT_AND_DOWNSTREAM, "Decision — how long a run waits".

Line 1 and line 2 are written against the previous check, which only asked
whether a success sat inside the window. They fail on that code.
"""

from datetime import UTC, datetime, timedelta

import pytest
from cryptography.fernet import Fernet
from sqlalchemy import select

from datanika.models.connection import ConnectionType
from datanika.models.dependency import Dependency, NodeType
from datanika.models.run import Run, RunStatus
from datanika.models.transformation import Materialization
from datanika.models.user import Organization
from datanika.services.connection_service import ConnectionService
from datanika.services.dependency_check import check_upstream_dependencies
from datanika.services.dependency_service import DependencyService
from datanika.services.encryption import EncryptionService
from datanika.services.execution_service import ExecutionService
from datanika.services.transformation_service import TransformationService
from datanika.services.upload_service import UploadService
from tests.factories import make_org_admin

T0 = datetime(2026, 12, 23, 2, 0, tzinfo=UTC)


@pytest.fixture
def org(db_session):
    row = Organization(name="Wait", slug="wait-clock")
    db_session.add(row)
    db_session.flush()
    return row


@pytest.fixture
def world(db_session, org):
    key = Fernet.generate_key().decode()
    encryption = EncryptionService(key)
    connections = ConnectionService(encryption)
    uploads = UploadService(connections)
    transforms = TransformationService()
    deps = DependencyService(uploads, transforms)
    admin = make_org_admin(db_session, org.id)
    src = connections.create_connection(
        db_session, org.id, "Src", ConnectionType.POSTGRES, {"h": "x"}, actor_user_id=admin
    )
    dst = connections.create_connection(
        db_session,
        org.id,
        "Dst",
        ConnectionType.BIGQUERY,
        {"project": "p", "dataset": "d"},
        actor_user_id=admin,
    )

    def upload(name):
        return uploads.create_upload(
            db_session, org.id, name, "desc", src.id, dst.id, {}, actor_user_id=admin
        )

    def model(name="daily"):
        return transforms.create_transformation(
            db_session,
            org.id,
            name,
            "SELECT 1",
            Materialization.VIEW,
            actor_user_id=admin,
        )

    def edge(upstream, downstream, minutes=30):
        return deps.add_dependency(
            db_session,
            org.id,
            NodeType.UPLOAD,
            upstream.id,
            NodeType.TRANSFORMATION,
            downstream.id,
            check_timeframe_value=minutes,
            check_timeframe_unit="minutes",
        )

    return upload, model, edge, deps


def _run(session, org_id, upload, status, *, started_at=None, finished_at=None):
    row = Run(
        org_id=org_id,
        target_type=NodeType.UPLOAD,
        target_id=upload.id,
        status=status,
        started_at=started_at,
        finished_at=finished_at,
    )
    session.add(row)
    session.flush()
    return row


def _check(session, org, model, deps, now, **clocks):
    return check_upstream_dependencies(
        session,
        org.id,
        NodeType.TRANSFORMATION,
        model.id,
        dep_service=deps,
        now=now,
        **clocks,
    )


def test_line_1_an_upload_that_is_running_waits_until_sixty_minutes(db_session, org, world):
    """Line 1. A success inside the window does not make a mid-write table ready."""
    upload, model, edge, deps = world
    orders = upload("orders")
    daily = model()
    edge(orders, daily, minutes=60)
    _run(
        db_session,
        org.id,
        orders,
        RunStatus.SUCCESS,
        finished_at=T0 - timedelta(minutes=5),
    )
    _run(db_session, org.id, orders, RunStatus.RUNNING, started_at=T0)
    now = T0 + timedelta(minutes=5)

    result = _check(db_session, org, daily, deps, now)

    assert result.decision == "wait"
    assert result.satisfied is False
    assert result.waiting_names == ["orders"]
    assert result.waiting_until == now + timedelta(minutes=60)
    assert result.first_in_progress_at == now
    assert "upload:" not in " ".join(result.waiting_names)


def test_line_2_a_failed_latest_run_fails_this_check_and_links_it(db_session, org, world):
    """Line 2. The five-minute clock does not keep a failed upstream waiting."""
    upload, model, edge, deps = world
    orders = upload("orders")
    daily = model()
    edge(orders, daily, minutes=30)
    _run(
        db_session,
        org.id,
        orders,
        RunStatus.SUCCESS,
        finished_at=datetime(2026, 12, 23, 1, 0, tzinfo=UTC),
    )
    failed = _run(
        db_session,
        org.id,
        orders,
        RunStatus.FAILED,
        finished_at=datetime(2026, 12, 23, 2, 4, tzinfo=UTC),
    )
    now = datetime(2026, 12, 23, 2, 5, tzinfo=UTC)

    result = _check(db_session, org, daily, deps, now)

    assert result.decision == "fail"
    assert result.fail_kind == "failed"
    assert result.fail_name == "orders"
    assert result.fail_run_id == failed.id
    assert result.waiting_until is None
    assert "upload:" not in (result.fail_name or "")


def test_a_later_failure_does_not_veto_an_older_success_inside_the_window(db_session, org, world):
    upload, model, edge, deps = world
    orders = upload("orders")
    daily = model()
    edge(orders, daily, minutes=30)
    _run(
        db_session,
        org.id,
        orders,
        RunStatus.SUCCESS,
        finished_at=datetime(2026, 12, 23, 1, 50, tzinfo=UTC),
    )
    _run(
        db_session,
        org.id,
        orders,
        RunStatus.FAILED,
        finished_at=datetime(2026, 12, 23, 2, 4, tzinfo=UTC),
    )

    result = _check(db_session, org, daily, deps, datetime(2026, 12, 23, 2, 5, tzinfo=UTC))

    assert result.decision == "proceed"
    assert result.satisfied is True


def test_the_latest_run_is_the_later_finish_not_the_later_id(db_session, org, world):
    """Run 10 finishes at 02:10 success, run 11 at 02:00 failed. Line 3, no link."""
    upload, model, edge, deps = world
    orders = upload("orders")
    daily = model()
    edge(orders, daily, minutes=5)
    failed = _run(
        db_session,
        org.id,
        orders,
        RunStatus.FAILED,
        finished_at=datetime(2026, 12, 23, 2, 0, tzinfo=UTC),
    )
    _run(
        db_session,
        org.id,
        orders,
        RunStatus.SUCCESS,
        finished_at=datetime(2026, 12, 23, 2, 10, tzinfo=UTC),
    )
    now = datetime(2026, 12, 23, 2, 20, tzinfo=UTC)
    first = now - timedelta(minutes=1)

    result = _check(db_session, org, daily, deps, now, first_unsatisfied_at=first)

    assert result.decision == "wait"
    assert result.fail_run_id is None
    assert result.fail_run_id != failed.id
    assert result.waiting_until == first + timedelta(minutes=5)


def test_line_2_names_the_earlier_finish_then_the_lower_edge(db_session, org, world):
    upload, model, edge, deps = world
    orders = upload("orders")
    customers = upload("customers")
    daily = model()
    edge(orders, daily, minutes=30)
    edge(customers, daily, minutes=30)
    orders_run = _run(
        db_session,
        org.id,
        orders,
        RunStatus.FAILED,
        finished_at=datetime(2026, 12, 23, 2, 2, tzinfo=UTC),
    )
    _run(
        db_session,
        org.id,
        customers,
        RunStatus.FAILED,
        finished_at=datetime(2026, 12, 23, 2, 4, tzinfo=UTC),
    )

    result = _check(db_session, org, daily, deps, datetime(2026, 12, 23, 2, 5, tzinfo=UTC))

    assert result.decision == "fail"
    assert result.fail_name == "orders"
    assert result.fail_run_id == orders_run.id


def test_a_failure_is_named_ahead_of_an_edge_that_has_not_run(db_session, org, world):
    upload, model, edge, deps = world
    orders = upload("orders")
    customers = upload("customers")
    daily = model()
    edge(orders, daily, minutes=30)
    edge(customers, daily, minutes=30)
    failed = _run(
        db_session,
        org.id,
        orders,
        RunStatus.FAILED,
        finished_at=datetime(2026, 12, 23, 2, 2, tzinfo=UTC),
    )

    result = _check(db_session, org, daily, deps, datetime(2026, 12, 23, 2, 3, tzinfo=UTC))

    assert result.decision == "fail"
    assert result.fail_name == "orders"
    assert result.fail_run_id == failed.id


def test_the_short_clock_is_already_past_when_the_long_wait_ends(db_session, org, world):
    upload, model, edge, deps = world
    orders = upload("orders")
    customers = upload("customers")
    daily = model()
    edge(orders, daily, minutes=30)
    edge(customers, daily, minutes=30)
    _run(db_session, org.id, orders, RunStatus.RUNNING, started_at=T0)
    first = datetime(2026, 12, 23, 2, 5, tzinfo=UTC)
    seen = _check(
        db_session,
        org,
        daily,
        deps,
        first,
        first_unsatisfied_at=first,
        first_in_progress_at=first,
    )
    assert seen.decision == "wait"
    assert seen.waiting_until == first + timedelta(minutes=60)

    _run(
        db_session,
        org.id,
        orders,
        RunStatus.SUCCESS,
        finished_at=datetime(2026, 12, 23, 2, 12, tzinfo=UTC),
    )
    # The running row is still there. Settle it so the upstream is idle.
    running = db_session.execute(
        select(Run).where(Run.target_id == orders.id, Run.status == RunStatus.RUNNING)
    ).scalar_one()
    running.status = RunStatus.SUCCESS
    running.finished_at = datetime(2026, 12, 23, 2, 12, tzinfo=UTC)
    db_session.flush()

    later = datetime(2026, 12, 23, 2, 13, tzinfo=UTC)
    result = _check(
        db_session,
        org,
        daily,
        deps,
        later,
        first_unsatisfied_at=first,
        first_in_progress_at=first,
    )

    assert result.decision == "fail"
    assert result.fail_kind == "not_in_window"
    assert result.fail_name == "customers"
    assert result.fail_run_id is None


def test_the_short_deadline_returns_when_the_long_wait_ends_inside_five_minutes(
    db_session, org, world
):
    upload, model, edge, deps = world
    orders = upload("orders")
    customers = upload("customers")
    daily = model()
    edge(orders, daily, minutes=30)
    edge(customers, daily, minutes=30)
    first = datetime(2026, 12, 23, 2, 5, tzinfo=UTC)
    running = _run(db_session, org.id, orders, RunStatus.RUNNING, started_at=first)
    running.status = RunStatus.SUCCESS
    running.finished_at = datetime(2026, 12, 23, 2, 7, tzinfo=UTC)
    db_session.flush()

    result = _check(
        db_session,
        org,
        daily,
        deps,
        datetime(2026, 12, 23, 2, 8, tzinfo=UTC),
        first_unsatisfied_at=first,
        first_in_progress_at=first,
    )

    assert result.decision == "wait"
    assert result.waiting_names == ["customers"]
    assert result.waiting_until == datetime(2026, 12, 23, 2, 10, tzinfo=UTC)


def test_a_missing_name_is_readable_and_not_a_type_id(db_session, org, world):
    _upload, model, _edge, deps = world
    daily = model()
    db_session.add(
        Dependency(
            org_id=org.id,
            upstream_type=NodeType.UPLOAD,
            upstream_id=999_999,
            downstream_type=NodeType.TRANSFORMATION,
            downstream_id=daily.id,
            check_timeframe_value=30,
            check_timeframe_unit="minutes",
        )
    )
    db_session.flush()

    result = _check(db_session, org, daily, deps, T0)

    assert result.decision == "wait"
    assert result.waiting_names == ["removed upload"]
    assert "upload:999999" not in result.waiting_names
    assert all(":" not in name for name in result.waiting_names)


def test_a_deleted_run_and_another_org_do_not_count(db_session, org, world):
    upload, model, edge, deps = world
    orders = upload("orders")
    daily = model()
    edge(orders, daily, minutes=30)
    gone = _run(
        db_session,
        org.id,
        orders,
        RunStatus.SUCCESS,
        finished_at=T0 - timedelta(minutes=1),
    )
    gone.deleted_at = T0
    other = Organization(name="Other", slug="wait-other")
    db_session.add(other)
    db_session.flush()
    db_session.add(
        Run(
            org_id=other.id,
            target_type=NodeType.UPLOAD,
            target_id=orders.id,
            status=RunStatus.SUCCESS,
            finished_at=T0 - timedelta(minutes=1),
        )
    )
    db_session.flush()

    result = _check(db_session, org, daily, deps, T0)

    assert result.decision == "wait"
    assert result.satisfied is False


def test_an_edge_with_no_window_holds_only_while_that_upstream_is_in_progress(
    db_session, org, world
):
    upload, model, _edge, deps = world
    customers = upload("customers")
    daily = model()
    db_session.add(
        Dependency(
            org_id=org.id,
            upstream_type=NodeType.UPLOAD,
            upstream_id=customers.id,
            downstream_type=NodeType.TRANSFORMATION,
            downstream_id=daily.id,
        )
    )
    db_session.flush()
    running = _run(db_session, org.id, customers, RunStatus.RUNNING, started_at=T0)

    held = _check(db_session, org, daily, deps, T0 + timedelta(minutes=5))
    assert held.decision == "wait"
    assert held.waiting_names == ["customers"]

    running.status = RunStatus.FAILED
    running.finished_at = T0 + timedelta(minutes=12)
    db_session.flush()
    released = _check(db_session, org, daily, deps, T0 + timedelta(minutes=13))
    assert released.decision == "proceed"


def test_two_in_progress_names_join_in_edge_order_and_the_failure_picks_the_earliest_start(
    db_session, org, world
):
    upload, model, edge, deps = world
    orders = upload("orders")
    customers = upload("customers")
    daily = model()
    edge(orders, daily, minutes=60)
    edge(customers, daily, minutes=60)
    _run(
        db_session,
        org.id,
        orders,
        RunStatus.RUNNING,
        started_at=datetime(2026, 12, 23, 2, 40, tzinfo=UTC),
    )
    _run(db_session, org.id, orders, RunStatus.PENDING, started_at=None)
    _run(
        db_session,
        org.id,
        customers,
        RunStatus.RUNNING,
        started_at=datetime(2026, 12, 23, 2, 50, tzinfo=UTC),
    )
    first = datetime(2026, 12, 23, 2, 5, tzinfo=UTC)
    deadline = first + timedelta(minutes=60)

    waiting = _check(
        db_session,
        org,
        daily,
        deps,
        first,
        first_unsatisfied_at=first,
        first_in_progress_at=first,
    )
    assert waiting.waiting_names == ["orders", "customers"]

    failed = _check(
        db_session,
        org,
        daily,
        deps,
        deadline,
        first_unsatisfied_at=first,
        first_in_progress_at=first,
    )
    assert failed.decision == "fail"
    assert failed.fail_kind == "still_running"
    assert failed.fail_name == "orders"
    assert failed.fail_run_id is None


def test_a_cancelled_latest_run_links_that_run(db_session, org, world):
    upload, model, edge, deps = world
    orders = upload("orders")
    daily = model()
    edge(orders, daily, minutes=30)
    cancelled = _run(
        db_session,
        org.id,
        orders,
        RunStatus.CANCELLED,
        finished_at=T0,
    )

    result = _check(db_session, org, daily, deps, T0 + timedelta(minutes=1))

    assert result.decision == "fail"
    assert result.fail_kind == "cancelled"
    assert result.fail_run_id == cancelled.id


def test_the_starter_runs_the_same_lines_and_starts_only_on_line_4(
    db_session, org, world, monkeypatch
):
    """Unscheduled: nothing is created until every windowed edge is satisfied."""
    calls: list[dict] = []
    monkeypatch.setattr(
        "datanika.tasks.transformation_tasks.run_transformation_task.delay",
        lambda **kwargs: calls.append(kwargs),
    )
    upload, model, edge, _deps = world
    orders = upload("orders")
    customers = upload("customers")
    daily = model()
    edge(orders, daily, minutes=30)
    edge(customers, daily, minutes=30)
    svc = ExecutionService()

    def finish(target, status):
        run = svc.create_run(db_session, org.id, NodeType.UPLOAD, target.id)
        if status == RunStatus.SUCCESS:
            svc.complete_run(db_session, org.id, run.id, rows_loaded=1, logs="ok")
        else:
            svc.fail_run(db_session, org.id, run.id, error_message="no", logs="no")
        db_session.commit()
        return run

    finish(orders, RunStatus.SUCCESS)
    assert _downstream(db_session, org.id, daily.id) == []
    assert calls == []
    failed = finish(customers, RunStatus.FAILED)
    assert _downstream(db_session, org.id, daily.id) == []
    assert calls == []
    assert failed.status == RunStatus.FAILED

    customers_ok = svc.create_run(db_session, org.id, NodeType.UPLOAD, customers.id)
    svc.complete_run(db_session, org.id, customers_ok.id, rows_loaded=1, logs="ok")
    db_session.commit()
    started = _downstream(db_session, org.id, daily.id)
    assert len(started) == 1
    assert started[0].status == RunStatus.PENDING
    assert started[0].caused_by_run_id == customers_ok.id
    assert calls == [{"run_id": started[0].id, "org_id": org.id, "scheduled": True}]


def _downstream(session, org_id, model_id):
    return list(
        session.execute(
            select(Run)
            .where(
                Run.org_id == org_id,
                Run.target_type == NodeType.TRANSFORMATION,
                Run.target_id == model_id,
            )
            .order_by(Run.id)
        )
        .scalars()
        .all()
    )
