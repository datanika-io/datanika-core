"""Fail a live pending run whose queue message is gone.

There is no pending-run age timeout. A message that is queued, unacked, or
waiting on retry keeps the row pending, however old. The five-minute grace
covers a just-committed dispatch. Slot-wait and dependency-wait failures keep
their own sentences.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Protocol

from sqlalchemy import select
from sqlalchemy.orm import Session

from datanika.models.run import Run, RunStatus
from datanika.services.broker_holds_run import BrokerUnreadableError, run_ids_held_by_broker
from datanika.services.execution_service import ExecutionService

__all__ = [
    "QUEUE_MESSAGE_LOST",
    "BrokerUnreadableError",
    "sweep_pending_runs_whose_message_is_gone",
]

QUEUE_MESSAGE_LOST = (
    "This run did not start: its queue message was lost before a worker took it. "
    "Nothing was read or loaded. Run it again."
)
LOST_MESSAGE_GRACE = timedelta(minutes=5)


class _Broker(Protocol):
    def run_ids_held(self) -> set[int]: ...


class _LiveBroker:
    def run_ids_held(self) -> set[int]:
        return run_ids_held_by_broker()


def _held(broker: _Broker) -> set[int]:
    try:
        return set(broker.run_ids_held())
    except BrokerUnreadableError:
        raise
    except Exception as exc:
        raise BrokerUnreadableError("broker read failed") from exc


def sweep_pending_runs_whose_message_is_gone(
    session: Session,
    *,
    broker: _Broker | None = None,
    now: datetime | None = None,
) -> int:
    """Fail pending rows older than the grace whose broker holds no message.

    An unreadable broker raises :class:`BrokerUnreadableError` and writes nothing.
    """
    reader = _LiveBroker() if broker is None else broker
    clock = datetime.now(UTC) if now is None else now
    if clock.tzinfo is None:
        clock = clock.replace(tzinfo=UTC)
    cutoff = clock - LOST_MESSAGE_GRACE

    _held(reader)
    candidates = list(
        session.execute(
            select(Run.id, Run.org_id, Run.created_at).where(
                Run.status == RunStatus.PENDING,
                Run.deleted_at.is_(None),
            )
        ).all()
    )
    # A message can land between the first read and the write. Read again and
    # fail only a run that is still absent.
    held = _held(reader)

    # `fail_run` can spend seconds in `run.failed` delivery. Read the broker
    # again for each row immediately before that write. Announce only after
    # every read in this sweep has succeeded: the task commits only after this
    # function returns, and an unreadable broker must announce nothing.
    service = ExecutionService()
    failed_runs: list[Run] = []
    for run_id, org_id, created_at in candidates:
        created = created_at
        if created.tzinfo is None:
            created = created.replace(tzinfo=UTC)
        if created > cutoff:
            continue
        if run_id in held:
            continue
        if run_id in _held(reader):
            continue
        result = service.fail_run(
            session,
            org_id,
            run_id,
            error_message=QUEUE_MESSAGE_LOST,
            logs=QUEUE_MESSAGE_LOST,
            require_pending=True,
            announce_failure=False,
        )
        # `fail_run` returns None when the pending claim loses, including when
        # another writer already failed and announced that row.
        if result is not None and result.status == RunStatus.FAILED:
            failed_runs.append(result)

    from datanika.hooks import announce

    for run in failed_runs:
        announce(
            "run.failed",
            session=session,
            org_id=run.org_id,
            run_id=run.id,
            status=RunStatus.FAILED.value,
            error_message=run.error_message,
            target_type=getattr(run.target_type, "value", run.target_type),
            target_id=run.target_id,
        )
    session.flush()
    return len(failed_runs)
