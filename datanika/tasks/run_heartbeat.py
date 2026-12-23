"""Keep a claimed run's heartbeat fresh while its engine call blocks (core#1764)."""

from __future__ import annotations

import logging
import threading
from collections.abc import Iterator
from contextlib import contextmanager

logger = logging.getLogger(__name__)

HEARTBEAT_INTERVAL_S = 60


@contextmanager
def heartbeat_while_working(
    org_id: int, run_id: int, *, interval_s: float = HEARTBEAT_INTERVAL_S
) -> Iterator[None]:
    """Write ``heartbeat_at`` on a session that is not the engine's.

    One dlt or dbt call can last hours, and it holds the task's session. The
    sweep reads the column from other transactions, so the tick uses its own.
    """
    stop = threading.Event()

    def _loop() -> None:
        from datanika.db import get_sync_session
        from datanika.services.execution_service import ExecutionService

        while not stop.wait(interval_s):
            # Opening and closing sit inside the loop. Either one raising used
            # to kill the thread, and the sweep then failed a live run.
            session = None
            try:
                session = get_sync_session()
                ExecutionService().touch_heartbeat(session, org_id, run_id)
                session.commit()
            except Exception:
                logger.exception("heartbeat failed for run %s", run_id)
                if session is not None:
                    try:
                        session.rollback()
                    except Exception:
                        logger.exception("heartbeat rollback failed for run %s", run_id)
            finally:
                if session is not None:
                    try:
                        session.close()
                    except Exception:
                        logger.exception("heartbeat close failed for run %s", run_id)

    thread = threading.Thread(target=_loop, name=f"heartbeat-{run_id}", daemon=True)
    thread.start()
    try:
        yield
    finally:
        stop.set()
        thread.join(timeout=2)
