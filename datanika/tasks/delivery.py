"""A redelivered run task acknowledges and does nothing (core#1764)."""

from __future__ import annotations

import logging

from datanika.models.run import RunStatus
from datanika.services.execution_service import get_org_run

logger = logging.getLogger(__name__)


def duplicate_delivery(org_id: int, run_id: int) -> bool:
    """True when this delivery must not take a slot, check deps, or start the engine.

    A pending run is the first delivery, or a retry that is still waiting, and
    returns False. Anything else logs one line and returns True so the task can
    acknowledge the message.
    """
    from datanika.db import get_sync_session

    session = get_sync_session()
    try:
        run = get_org_run(session, org_id, run_id)
        if run is not None and run.status == RunStatus.PENDING:
            return False
        state = "missing" if run is None else run.status.value
        logger.info("Run %s is %s; this delivery does nothing", run_id, state)
        return True
    finally:
        session.close()
