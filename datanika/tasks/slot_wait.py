"""One slot wait for the three run tasks (core#1763).

Celery keeps a single ``request.retries`` for a task. The dependency wait and the
slot wait both used to read it, so a run that had already waited for a slot could
fail its dependency check without waiting for the dependency at all. Each wait
now carries its own count in the retry kwargs, and the task's Celery retry cap
stays unset so it cannot become a third, shared budget.
"""

from __future__ import annotations

from collections.abc import Callable

from celery.exceptions import MaxRetriesExceededError

SLOT_RETRY_COUNTDOWN = 30
SLOT_MAX_RETRIES = 60


def slot_exhausted_message(limit: int) -> str:
    minutes = (SLOT_MAX_RETRIES * SLOT_RETRY_COUNTDOWN) // 60
    return (
        f"This run did not start: all {limit} parallel run slots of this organisation "
        f"were busy for {minutes} minutes. Nothing was read or loaded. "
        "Run it again, or spread the schedules out."
    )


def wait_kwargs(
    *,
    run_id: int,
    org_id: int,
    scheduled: bool,
    slot_attempts: int,
    dep_attempts: int,
    dep_unsatisfied_at: str | None = None,
    dep_in_progress_at: str | None = None,
) -> dict:
    return {
        "run_id": run_id,
        "org_id": org_id,
        "scheduled": scheduled,
        "slot_attempts": slot_attempts,
        "dep_attempts": dep_attempts,
        "dep_unsatisfied_at": dep_unsatisfied_at,
        "dep_in_progress_at": dep_in_progress_at,
    }


def _fail_slot_exhausted(org_id: int, run_id: int) -> None:
    from datanika.db import get_sync_session
    from datanika.services.concurrency_service import get_max_parallel
    from datanika.services.execution_service import ExecutionService

    session = get_sync_session()
    try:
        service = ExecutionService()
        # A cancel during this attempt already has its own record. fail_run
        # would keep the status and still replace the log with the slot text.
        if service.is_cancelled_now(session, org_id, run_id):
            from datanika.services.execution_service import get_org_run
            from datanika.tasks.delivery import record_cancel_before_start

            run = get_org_run(session, org_id, run_id)
            if run is not None and not run.logs:
                record_cancel_before_start(session, org_id, run)
            session.commit()
            return
        message = slot_exhausted_message(get_max_parallel(org_id))
        service.fail_run(
            session,
            org_id,
            run_id,
            error_message=message,
            logs=message,
            preserve_cancelled_record=True,
        )
        session.commit()
    finally:
        session.close()


def run_when_slot_available(
    task,
    *,
    kind: str,
    body: Callable[[], None],
    run_id: int,
    org_id: int,
    scheduled: bool,
    slot_attempts: int,
    dep_attempts: int,
    dep_unsatisfied_at: str | None = None,
    dep_in_progress_at: str | None = None,
) -> None:
    """Run ``body`` once this attempt holds a slot.

    A busy organisation retries with ``slot_attempts`` increased by one. That
    count is not Celery's. When it is already at the budget, the run is failed
    (or left cancelled) and ``body`` is not called. A denied acquire is rolled
    back inside ``acquire``, and this path does not call ``release``.
    """
    from datanika.services.concurrency_service import acquire, release
    from datanika.tasks.run_outcome import raise_if_run_failed

    if not acquire(org_id):
        if slot_attempts >= SLOT_MAX_RETRIES:
            _fail_slot_exhausted(org_id, run_id)
            raise_if_run_failed(org_id, run_id, kind)
            return
        try:
            raise task.retry(
                args=(),
                countdown=SLOT_RETRY_COUNTDOWN,
                kwargs=wait_kwargs(
                    run_id=run_id,
                    org_id=org_id,
                    scheduled=scheduled,
                    slot_attempts=slot_attempts + 1,
                    dep_attempts=dep_attempts,
                    dep_unsatisfied_at=dep_unsatisfied_at,
                    dep_in_progress_at=dep_in_progress_at,
                ),
            )
        except MaxRetriesExceededError:
            # A Celery cap, if one is put back, must still end the run. Leaving
            # it pending is the defect this helper exists to close.
            _fail_slot_exhausted(org_id, run_id)
            raise_if_run_failed(org_id, run_id, kind)
            return

    try:
        body()
    finally:
        release(org_id)
    raise_if_run_failed(org_id, run_id, kind)
