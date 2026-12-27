"""Dependency check helpers for Celery tasks.

The wait is two absolute clocks, not a count of attempts. The task's Celery
retry cap stays unset (``max_retries=None``). Each wake also passes
``max_retries`` one past the current delivery, so a cap added later cannot
end the wait, and a cap that is already exhausted is replaced by a fresh
``apply_async`` of the same clocks.
"""

import json
import logging
from datetime import UTC, datetime

from celery.exceptions import Ignore, MaxRetriesExceededError

from datanika.models.dependency import NodeType
from datanika.models.run import RunStatus
from datanika.services.dependency_check import check_upstream_dependencies
from datanika.services.execution_service import ExecutionService, get_org_run
from datanika.services.wait_copy import english_sentence

logger = logging.getLogger(__name__)

DEPENDENCY_RETRY_COUNTDOWN = 60


def _as_utc(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def _parse_clock(value: str | None) -> datetime | None:
    if not value:
        return None
    parsed = datetime.fromisoformat(value)
    return _as_utc(parsed)


def _dump_clock(value: datetime | None) -> str | None:
    stamp = _as_utc(value)
    if stamp is None:
        return None
    return stamp.isoformat()


def _carried_clock(stored: datetime | None, raw: str | None) -> datetime | None:
    """Keep the earlier clock. A null column has been cleared and must stay clear."""
    stored_utc = _as_utc(stored)
    if stored_utc is None:
        return None
    parsed = _parse_clock(raw)
    if parsed is None:
        return stored_utc
    return min(stored_utc, parsed)


def _retries_so_far(task) -> int:
    request = getattr(task, "request", None)
    retries = getattr(request, "retries", 0)
    if isinstance(retries, int):
        return retries
    return 0


def check_deps_or_retry(
    task,
    run_id: int,
    org_id: int,
    node_type: NodeType,
    session=None,
    dep_attempts: int = 0,
    retry_kwargs: dict | None = None,
    dep_unsatisfied_at: str | None = None,
    dep_in_progress_at: str | None = None,
    now: datetime | None = None,
) -> None:
    """Check upstream dependencies; wake again in 60 seconds when the run must wait.

    ``dep_attempts`` is accepted so a message from the previous release still
    deserialises. It does not decide the wait.
    """
    del dep_attempts
    own_session = session is None
    if own_session:
        from datanika.db import get_sync_session

        session = get_sync_session()

    try:
        run = get_org_run(session, org_id, run_id)
        if run is None or run.deleted_at is not None or run.status != RunStatus.PENDING:
            return

        unsatisfied_at = _carried_clock(run.dep_unsatisfied_at, dep_unsatisfied_at)
        in_progress_at = _carried_clock(run.dep_in_progress_at, dep_in_progress_at)
        result = check_upstream_dependencies(
            session,
            org_id,
            node_type,
            run.target_id,
            now=now,
            first_unsatisfied_at=unsatisfied_at,
            first_in_progress_at=in_progress_at,
        )
        run.dep_unsatisfied_at = result.first_unsatisfied_at
        run.dep_in_progress_at = result.first_in_progress_at

        if result.decision == "proceed":
            # The wait is over. Leaving either clock would make the next
            # delivery, including a slot retry, fail on a deadline that already
            # passed. Commit the clear: the session close below would roll it back.
            run.dep_unsatisfied_at = None
            run.dep_in_progress_at = None
            run.dep_waiting_for = None
            run.dep_waiting_until = None
            if own_session:
                session.commit()
            else:
                session.flush()
            return

        if result.decision == "fail":
            # A wake can land the upstream success after this check decided
            # fail. Re-read before writing the failure.
            session.refresh(run)
            if run.status != RunStatus.PENDING:
                return
            result = check_upstream_dependencies(
                session,
                org_id,
                node_type,
                run.target_id,
                now=now,
                first_unsatisfied_at=unsatisfied_at,
                first_in_progress_at=in_progress_at,
            )
            if result.decision == "proceed":
                run.dep_unsatisfied_at = None
                run.dep_in_progress_at = None
                run.dep_waiting_for = None
                run.dep_waiting_until = None
                if own_session:
                    session.commit()
                else:
                    session.flush()
                return
            if result.decision != "fail":
                run.dep_waiting_for = json.dumps(result.waiting_names)
                run.dep_waiting_until = result.waiting_until
                session.flush()
                if own_session:
                    session.commit()
                kwargs = dict(retry_kwargs or {})
                kwargs["dep_unsatisfied_at"] = _dump_clock(result.first_unsatisfied_at)
                kwargs["dep_in_progress_at"] = _dump_clock(result.first_in_progress_at)
                try:
                    raise task.retry(
                        args=(),
                        countdown=DEPENDENCY_RETRY_COUNTDOWN,
                        max_retries=_retries_so_far(task) + 1,
                        kwargs=kwargs,
                    )
                except MaxRetriesExceededError:
                    task.apply_async(kwargs=kwargs, countdown=DEPENDENCY_RETRY_COUNTDOWN)
                    raise Ignore() from None
            run.dep_waiting_for = None
            run.dep_waiting_until = None
            deadline = "" if result.deadline is None else str(result.deadline)
            sentence = english_sentence(
                result.fail_kind or "not_in_window",
                name=result.fail_name or "removed upstream",
                deadline=deadline,
                run_id="" if result.fail_run_id is None else str(result.fail_run_id),
            )
            failed = ExecutionService().fail_run(
                session,
                org_id,
                run_id,
                error_message=sentence,
                logs=sentence,
                require_pending=True,
            )
            if own_session:
                session.commit()
            else:
                session.flush()
            if failed is None:
                session.refresh(run)
                if run.status != RunStatus.FAILED:
                    return
                raise MaxRetriesExceededError()
            if failed.status != RunStatus.FAILED:
                return
            raise MaxRetriesExceededError()

        run.dep_waiting_for = json.dumps(result.waiting_names)
        run.dep_waiting_until = result.waiting_until
        session.flush()
        if own_session:
            session.commit()

        kwargs = dict(retry_kwargs or {})
        kwargs["dep_unsatisfied_at"] = _dump_clock(result.first_unsatisfied_at)
        kwargs["dep_in_progress_at"] = _dump_clock(result.first_in_progress_at)
        logger.info(
            "Run %d is waiting for %s until %s",
            run_id,
            ", ".join(result.waiting_names),
            result.waiting_until,
        )
        try:
            raise task.retry(
                args=(),
                countdown=DEPENDENCY_RETRY_COUNTDOWN,
                max_retries=_retries_so_far(task) + 1,
                kwargs=kwargs,
            )
        except MaxRetriesExceededError:
            task.apply_async(kwargs=kwargs, countdown=DEPENDENCY_RETRY_COUNTDOWN)
            raise Ignore() from None

    finally:
        if own_session:
            session.close()
