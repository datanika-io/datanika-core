"""A pending run whose queue message is gone is failed. Age alone is not the rule.

Queue time before a worker takes the message is unbounded. A message that is
queued, unacked, or waiting on retry keeps the row pending. The five-minute
grace covers a just-committed dispatch. It is not a timeout.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta

import pytest

from datanika.models.dependency import NodeType
from datanika.models.run import RunStatus
from datanika.models.user import Organization
from datanika.services.execution_service import ExecutionService
from datanika.tasks.slot_wait import slot_exhausted_message

QUEUE_MESSAGE_LOST = (
    "This run did not start: its queue message was lost before a worker took it. "
    "Nothing was read or loaded. Run it again."
)


@pytest.fixture
def svc():
    return ExecutionService()


@pytest.fixture
def org(db_session):
    org = Organization(name="Queue", slug=f"queue-{uuid.uuid4().hex[:8]}")
    db_session.add(org)
    db_session.flush()
    return org


def _pending(svc, db_session, org, *, age: timedelta):
    run = svc.create_run(db_session, org.id, NodeType.UPLOAD, 1)
    run.created_at = datetime.now(UTC) - age
    db_session.flush()
    return run


class _Broker:
    def __init__(self, held: set[int] | None = None, *, unreadable: bool = False):
        self.held = held or set()
        self.unreadable = unreadable

    def run_ids_held(self) -> set[int]:
        if self.unreadable:
            from datanika.services.pending_queue_sweep import BrokerUnreadableError

            raise BrokerUnreadableError("broker read failed")
        return set(self.held)


def test_a_pending_row_whose_message_is_still_held_stays_pending_after_any_age(
    svc, db_session, org
):
    from datanika.services.pending_queue_sweep import sweep_pending_runs_whose_message_is_gone

    run = _pending(svc, db_session, org, age=timedelta(hours=6))
    broker = _Broker({run.id})

    swept = sweep_pending_runs_whose_message_is_gone(db_session, broker=broker)

    db_session.refresh(run)
    assert swept == 0
    assert run.status == RunStatus.PENDING
    assert run.error_message is None
    assert run.finished_at is None


def test_a_pending_row_whose_message_is_gone_fails_with_the_lost_message_sentence(
    svc, db_session, org, monkeypatch
):
    from datanika.services.pending_queue_sweep import sweep_pending_runs_whose_message_is_gone

    run = _pending(svc, db_session, org, age=timedelta(minutes=6))
    announced: list[str] = []
    monkeypatch.setattr("datanika.hooks.announce", lambda event, **_kwargs: announced.append(event))

    swept = sweep_pending_runs_whose_message_is_gone(db_session, broker=_Broker())

    db_session.refresh(run)
    assert swept == 1
    assert run.status == RunStatus.FAILED
    assert run.error_message == QUEUE_MESSAGE_LOST
    assert run.logs == QUEUE_MESSAGE_LOST
    assert run.finished_at is not None
    assert announced == ["run.failed"]


def test_a_pending_row_younger_than_five_minutes_is_not_swept(svc, db_session, org):
    from datanika.services.pending_queue_sweep import sweep_pending_runs_whose_message_is_gone

    run = _pending(svc, db_session, org, age=timedelta(minutes=4))

    swept = sweep_pending_runs_whose_message_is_gone(db_session, broker=_Broker())

    db_session.refresh(run)
    assert swept == 0
    assert run.status == RunStatus.PENDING
    assert run.finished_at is None


def test_an_unreadable_broker_does_not_fail_a_pending_row(svc, db_session, org):
    from datanika.services.pending_queue_sweep import (
        BrokerUnreadableError,
        sweep_pending_runs_whose_message_is_gone,
    )

    run = _pending(svc, db_session, org, age=timedelta(hours=2))

    with pytest.raises(BrokerUnreadableError):
        sweep_pending_runs_whose_message_is_gone(db_session, broker=_Broker(unreadable=True))

    db_session.refresh(run)
    assert run.status == RunStatus.PENDING
    assert run.error_message is None


def test_a_late_unreadable_broker_announces_no_failure(svc, db_session, org, monkeypatch):
    from datanika.services.pending_queue_sweep import (
        BrokerUnreadableError,
        sweep_pending_runs_whose_message_is_gone,
    )

    first = _pending(svc, db_session, org, age=timedelta(minutes=10))
    second = _pending(svc, db_session, org, age=timedelta(minutes=10))
    announced: list[str] = []
    monkeypatch.setattr("datanika.hooks.announce", lambda event, **_kwargs: announced.append(event))
    writes = {"n": 0}
    real_fail = ExecutionService.fail_run

    def _count_fail(self, *args, **kwargs):
        result = real_fail(self, *args, **kwargs)
        writes["n"] += 1
        return result

    monkeypatch.setattr(
        "datanika.services.pending_queue_sweep.ExecutionService.fail_run",
        _count_fail,
    )

    class _FailsAfterFirstWrite:
        def run_ids_held(self) -> set[int]:
            if writes["n"] >= 1:
                raise BrokerUnreadableError("broker read failed")
            return set()

    nested = db_session.begin_nested()
    with pytest.raises(BrokerUnreadableError):
        sweep_pending_runs_whose_message_is_gone(db_session, broker=_FailsAfterFirstWrite())
    nested.rollback()

    assert announced == []
    db_session.refresh(first)
    db_session.refresh(second)
    assert first.status == RunStatus.PENDING
    assert second.status == RunStatus.PENDING
    assert first.error_message is None
    assert second.error_message is None


def test_a_row_already_failed_by_another_writer_is_not_announced_again(
    svc, db_session, org, monkeypatch
):
    from datanika.services.pending_queue_sweep import sweep_pending_runs_whose_message_is_gone

    run = _pending(svc, db_session, org, age=timedelta(minutes=10))
    announced: list[str] = []
    monkeypatch.setattr("datanika.hooks.announce", lambda event, **_kwargs: announced.append(event))

    class _FailsTheRowOnTheWriteRead:
        def __init__(self):
            self.reads = 0

        def run_ids_held(self) -> set[int]:
            self.reads += 1
            # The read immediately before the write. Another writer fails the
            # still-pending row and announces that failure first.
            if self.reads >= 3:
                svc.fail_run(
                    db_session,
                    org.id,
                    run.id,
                    error_message="already failed",
                    logs="already failed",
                    require_pending=True,
                )
            return set()

    swept = sweep_pending_runs_whose_message_is_gone(
        db_session, broker=_FailsTheRowOnTheWriteRead()
    )

    db_session.refresh(run)
    assert run.status == RunStatus.FAILED
    assert run.error_message == "already failed"
    assert announced == ["run.failed"]
    assert swept == 0


def test_a_message_that_returns_while_an_earlier_row_is_failed_keeps_the_later_row_pending(
    svc, db_session, org, monkeypatch
):
    from datanika.services.execution_service import ExecutionService
    from datanika.services.pending_queue_sweep import sweep_pending_runs_whose_message_is_gone

    first = _pending(svc, db_session, org, age=timedelta(minutes=10))
    second = _pending(svc, db_session, org, age=timedelta(minutes=10))
    broker = _Broker()
    real_fail = ExecutionService.fail_run

    def _fail_then_republish(self, session, org_id, run_id, *args, **kwargs):
        result = real_fail(self, session, org_id, run_id, *args, **kwargs)
        # The other run's message can return while this row is being failed.
        broker.held.update({first.id, second.id})
        return result

    monkeypatch.setattr(ExecutionService, "fail_run", _fail_then_republish)

    swept = sweep_pending_runs_whose_message_is_gone(db_session, broker=broker)

    db_session.refresh(first)
    db_session.refresh(second)
    statuses = {first.status, second.status}
    assert swept == 1
    assert statuses == {RunStatus.FAILED, RunStatus.PENDING}
    pending = first if first.status == RunStatus.PENDING else second
    failed = second if pending is first else first
    assert pending.error_message is None
    assert pending.finished_at is None
    assert failed.error_message == QUEUE_MESSAGE_LOST


def test_a_message_published_during_the_sweep_keeps_the_row_pending(svc, db_session, org):
    from datanika.services.pending_queue_sweep import sweep_pending_runs_whose_message_is_gone

    run = _pending(svc, db_session, org, age=timedelta(minutes=10))

    class _LateBroker:
        def __init__(self):
            self.reads = 0

        def run_ids_held(self) -> set[int]:
            self.reads += 1
            if self.reads >= 3:
                return {run.id}
            return set()

    swept = sweep_pending_runs_whose_message_is_gone(db_session, broker=_LateBroker())

    db_session.refresh(run)
    assert swept == 0
    assert run.status == RunStatus.PENDING
    assert run.error_message is None
    assert run.finished_at is None


def test_a_cancelled_row_stays_cancelled(svc, db_session, org):
    from datanika.services.pending_queue_sweep import sweep_pending_runs_whose_message_is_gone

    run = _pending(svc, db_session, org, age=timedelta(minutes=10))
    run.status = RunStatus.CANCELLED
    run.finished_at = datetime.now(UTC)
    db_session.flush()

    swept = sweep_pending_runs_whose_message_is_gone(db_session, broker=_Broker())

    db_session.refresh(run)
    assert swept == 0
    assert run.status == RunStatus.CANCELLED


def test_slot_wait_and_dependency_wait_keep_their_own_sentences():
    from datanika.services.pending_queue_sweep import QUEUE_MESSAGE_LOST as STORED
    from datanika.services.wait_copy import english_sentence

    slot = slot_exhausted_message(3)
    dep = english_sentence("failed", name="orders", deadline="", run_id="9")
    assert STORED == QUEUE_MESSAGE_LOST
    assert slot != QUEUE_MESSAGE_LOST
    assert dep != QUEUE_MESSAGE_LOST
    assert "queue message was lost" not in slot
    assert "queue message was lost" not in dep


def test_the_lost_message_sentence_is_in_every_locale():
    from datanika.i18n import get_translations

    english = get_translations("en")["runs.queue_message_lost"]
    assert english == QUEUE_MESSAGE_LOST
    for locale in ("en", "ru", "el", "de", "fr", "es", "zh", "ar", "sr"):
        value = get_translations(locale)["runs.queue_message_lost"]
        assert value
        if locale != "en":
            assert value != english


def test_runs_paints_the_lost_message_sentence_in_the_viewer_locale():
    from datanika.i18n import get_translations
    from datanika.ui.state.run_state import displayed_error_message

    english = get_translations("en")
    russian = get_translations("ru")
    assert displayed_error_message(english, QUEUE_MESSAGE_LOST) == QUEUE_MESSAGE_LOST
    painted = displayed_error_message(russian, QUEUE_MESSAGE_LOST)
    assert painted == russian["runs.queue_message_lost"]
    assert painted != QUEUE_MESSAGE_LOST
    assert displayed_error_message(russian, "slots busy") == "slots busy"
