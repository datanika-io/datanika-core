"""Dependency check helpers for Celery tasks."""

import logging

from celery.exceptions import MaxRetriesExceededError

from datanika.models.dependency import NodeType
from datanika.services.dependency_check import check_upstream_dependencies
from datanika.services.execution_service import ExecutionService, get_org_run

logger = logging.getLogger(__name__)

DEPENDENCY_RETRY_COUNTDOWN = 60
DEPENDENCY_MAX_RETRIES = 5


def check_deps_or_retry(
    task,
    run_id: int,
    org_id: int,
    node_type: NodeType,
    session=None,
    dep_attempts: int = 0,
    retry_kwargs: dict | None = None,
) -> None:
    """Check upstream dependencies; retry the Celery task if unsatisfied.

    When called from Celery, ``session`` is created internally.
    Tests pass it directly.

    If all dependencies are satisfied, returns normally (caller proceeds).
    If unsatisfied, calls ``task.retry()`` which raises ``Retry`` and
    re-enqueues the task.
    On ``MaxRetriesExceededError``, fails the run and re-raises.
    """
    own_session = session is None
    if own_session:
        from datanika.db import get_sync_session

        session = get_sync_session()

    try:
        run = get_org_run(session, org_id, run_id)
        if run is None:
            return

        result = check_upstream_dependencies(session, org_id, node_type, run.target_id)

        if result.satisfied:
            return

        unsatisfied_str = ", ".join(result.unsatisfied_nodes)
        error_msg = (
            f"Upstream dependencies not satisfied after "
            f"{DEPENDENCY_MAX_RETRIES} retries: {unsatisfied_str}"
        )
        # ``dep_attempts`` is this wait's own budget. Celery's ``request.retries``
        # is also incremented by the slot wait, so it must not decide this one.
        if dep_attempts >= DEPENDENCY_MAX_RETRIES:
            ExecutionService().fail_run(
                session, org_id, run_id, error_message=error_msg, logs=error_msg
            )
            if own_session:
                session.commit()
            raise MaxRetriesExceededError()

        logger.info(
            "Run %d: upstream dependencies not satisfied (%s), retrying...",
            run_id,
            unsatisfied_str,
        )
        kwargs = dict(retry_kwargs or {})
        kwargs["dep_attempts"] = dep_attempts + 1
        try:
            # args=() drops the positional pair. A retry that keeps them and also
            # sends run_id as a keyword raises TypeError and the run stays pending.
            raise task.retry(args=(), countdown=DEPENDENCY_RETRY_COUNTDOWN, kwargs=kwargs)
        except MaxRetriesExceededError:
            ExecutionService().fail_run(
                session, org_id, run_id, error_message=error_msg, logs=error_msg
            )
            if own_session:
                session.commit()
            raise

    finally:
        if own_session:
            session.close()
