"""A redelivered run task acknowledges and does nothing (core#1764)."""

from __future__ import annotations

import logging

from sqlalchemy.orm import Session

from datanika.models.run import CANCEL_REQUESTED_RUN_STATUSES, Run, RunStatus
from datanika.services.execution_service import get_org_run

logger = logging.getLogger(__name__)


def record_cancel_before_start(session: Session, org_id: int, run: Run | None) -> bool:
    """True when a cancel landed before the engine and that fact was not stored yet.

    A redelivery of a run that already started, or that already has ``rows_loaded``,
    must not take this path: the pre-flight record would replace a partial load
    with zero rows.
    """
    if run is None or run.status not in CANCEL_REQUESTED_RUN_STATUSES:
        return False
    if run.started_at is not None or run.rows_loaded is not None:
        return False
    from datanika.services.execution_service import ExecutionService

    ExecutionService().skip_if_cancelled(session, org_id, run.id)
    return True


def leave_without_starting(
    session: Session,
    org_id: int,
    run_id: int,
    run: Run | None,
    *,
    own_session: bool,
) -> None:
    """Stop this delivery. Record a pre-start cancel; otherwise log and acknowledge."""
    if record_cancel_before_start(session, org_id, run):
        if own_session:
            session.commit()
        return
    state = "missing" if run is None else run.status.value
    logger.info("Run %s is %s; this delivery does nothing", run_id, state)


def duplicate_delivery(org_id: int, run_id: int) -> bool:
    """True when this delivery must not take a slot, check deps, or start the engine.

    A pending run is the first delivery, or a retry that is still waiting, and
    returns False. A cancel that landed before the engine records that the
    engine never ran. Anything else logs one line and returns True so the task
    can acknowledge the message.
    """
    from datanika.db import get_sync_session

    session = get_sync_session()
    try:
        run = get_org_run(session, org_id, run_id)
        if run is not None and run.status == RunStatus.PENDING:
            return False
        leave_without_starting(session, org_id, run_id, run, own_session=True)
        return True
    finally:
        session.close()
