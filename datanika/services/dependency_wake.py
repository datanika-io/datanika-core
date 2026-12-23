"""Wake a run that is waiting on an upstream (core#1765 Part C).

The waiting state lives on the nullable dependency-wait columns. A waiting
run stays ``pending``. When an upstream reaches a terminal status, each
waiting direct downstream is dispatched again after commit. A sweep every
few minutes re-dispatches any waiting run the event missed, including after
a worker restart. Two dispatches still start one run: ``start_run`` claims
a pending row once (core#1764).
"""

from __future__ import annotations

from sqlalchemy import select
from sqlalchemy.orm import Session

from datanika.models.run import Run, RunStatus
from datanika.services.downstream_starter import _queue_dispatch


def wake_waiting_downstreams(session: Session, upstream: Run) -> int:
    """Queue a re-check of every waiting run that depends on ``upstream``."""
    from datanika.services.downstream_starter import _dependencies

    edges = _dependencies().get_downstream(
        session, upstream.org_id, upstream.target_type, upstream.target_id
    )
    woken = 0
    for edge in edges:
        same_node = (
            edge.downstream_type == upstream.target_type
            and edge.downstream_id == upstream.target_id
        )
        if same_node:
            continue
        waiting = session.execute(
            select(Run).where(
                Run.org_id == upstream.org_id,
                Run.target_type == edge.downstream_type,
                Run.target_id == edge.downstream_id,
                Run.status == RunStatus.PENDING,
                Run.deleted_at.is_(None),
                Run.dep_waiting_for.is_not(None),
            )
        ).scalars()
        for run in waiting:
            _queue_dispatch(session, run.id, run.org_id, run.target_type)
            woken += 1
    return woken


def sweep_dependency_waits(session: Session) -> int:
    """Re-dispatch every live pending run that is still marked waiting.

    The event is for speed. This sweep is what recovers a lost wake-up, a
    worker restart, and a deadline that passed while nothing woke the row.
    """
    rows = list(
        session.execute(
            select(Run).where(
                Run.status == RunStatus.PENDING,
                Run.deleted_at.is_(None),
                Run.dep_waiting_for.is_not(None),
            )
        )
        .scalars()
        .all()
    )
    for run in rows:
        _queue_dispatch(session, run.id, run.org_id, run.target_type)
    session.flush()
    return len(rows)
