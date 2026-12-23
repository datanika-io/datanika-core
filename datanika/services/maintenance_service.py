"""Maintenance service — cleanup orphaned files and stale artifacts.

⚠️ **There is deliberately no run-retention sweep here (core#1000).** ``purge_old_runs``
soft-deleted completed runs past 90 days, and **no reader could observe the mark**: this
codebase has no global soft-delete filter, and neither ``ExecutionService.list_runs`` /
``get_org_run`` nor ``dependency_check`` carries a ``deleted_at`` predicate. The one place
that does read ``Run.deleted_at`` is ``cleanup_orphaned_dlt_dirs`` below, and it selects
RUNNING/PENDING runs while the purge only ever marked SUCCESS/FAILED/CANCELLED — so the two
never intersected. The sweep therefore hid nothing and removed nothing, while logging a purge
count hourly from 2026-08-30 (core#653) — retention that read as enforced and was not.

Founder decision, 2026-09-03: **the published pages are right and the sweep was wrong.**
``datanika.io/privacy`` and ``/trust`` state that run history, run logs and configuration
metadata are retained *"for as long as the organization exists"*. Re-introducing a
time-based purge — here or anywhere — is a change to those pages first and to this file
second. Guarded by ``tests/test_tasks/test_maintenance_tasks.py::TestRunHistoryIsNeverPurged``.
"""

import logging
import os
import shutil
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

from sqlalchemy import select, update
from sqlalchemy.orm import Session

from datanika.models.run import NON_TERMINAL_RUN_STATUSES, Run, RunStatus
from datanika.models.uploaded_file import UploadedFile
from datanika.services.execution_service import bound_run_logs
from datanika.services.file_upload_service import resolve_archive_path

logger = logging.getLogger(__name__)


def cleanup_orphaned_dlt_dirs(
    pipelines_dir: str,
    max_age_hours: int = 24,
    session: Session | None = None,
) -> int:
    """Remove dlt pipeline working directories older than max_age_hours.

    When a DB session is provided, skips directories whose run is still
    RUNNING or PENDING — prevents deleting files mid-upload.

    Returns count of removed directories.
    """
    if not os.path.isdir(pipelines_dir):
        return 0

    # Collect active run IDs to protect their dirs
    active_run_ids: set[int] = set()
    if session is not None:
        active_runs = (
            session.execute(
                select(Run.id).where(
                    # §4 consumer #5, a data hazard: a non-terminal status missing from this
                    # list makes a LIVE worker's directory eligible for deletion.
                    Run.status.in_(NON_TERMINAL_RUN_STATUSES),
                    Run.deleted_at.is_(None),
                )
            )
            .scalars()
            .all()
        )
        active_run_ids = set(active_runs)

    cutoff = time.time() - (max_age_hours * 3600)
    removed = 0

    for entry in os.scandir(pipelines_dir):
        if not entry.is_dir():
            continue
        if entry.stat().st_mtime >= cutoff:
            continue
        # Extract run_id from dir name: pipeline_{id}_run_{run_id}
        run_id = _extract_run_id(entry.name)
        if run_id is not None and run_id in active_run_ids:
            logger.debug("Skipping dlt dir (run still active): %s", entry.path)
            continue
        shutil.rmtree(entry.path, ignore_errors=True)
        logger.info("Removed orphaned dlt dir: %s", entry.path)
        removed += 1

    return removed


#: How long a run may sit in ``CANCELLING`` before the sweep calls it (`SPEC_RUN_CANCELLATION`
#: §3.1). Long enough that an ordinary worker finishing its engine call confirms the stop itself;
#: short enough that a dead worker does not strand the run. The spec invites Engineering to argue
#: the number, not the existence.
CANCELLING_REAP_AFTER_MINUTES = 15

#: Five missed one-minute heartbeats. A live worker writes ``heartbeat_at`` about once a
#: minute from outside the engine call, so a long dlt or dbt call is not stale. NULL is
#: never selected: that row was started by code which does not write a heartbeat (core#1764).
HEARTBEAT_STALE_AFTER = timedelta(minutes=5)

WORKER_STOPPED = (
    "This run stopped because its worker stopped sending a heartbeat. "
    "Rows already written are still in the destination. "
    "Nothing was restarted automatically."
)


def reap_stuck_cancelling_runs(session: Session, after_minutes: int | None = None) -> int:
    """Terminate runs whose worker never acknowledged the stop (`SPEC_RUN_CANCELLATION` §3.1).

    A worker that dies mid-cancel leaves a run non-terminal **forever**, which is worse than the
    defect this whole change is about: ``wait_for_run`` polls until terminal, so every
    ``?wait=true`` client on that run burns its full timeout and the run never leaves the active
    set.

    ⚠️ **The clock is ``updated_at``, not a new column** (D4). ``TimestampMixin`` already stamps it
    on the status write, so it answers *how long has this been trying to stop* without a migration
    — and under blue/green a migration the previously-deployed code has never seen is a cost this
    does not need to pay for a timestamp already there.

    ``logs`` records that the worker never acknowledged, because a run that reads ``cancelled``
    with no explanation is indistinguishable from one the worker confirmed.
    """
    window = CANCELLING_REAP_AFTER_MINUTES if after_minutes is None else after_minutes
    cutoff = datetime.now(UTC) - timedelta(minutes=window)
    stuck = (
        session.execute(
            select(Run).where(
                Run.status == RunStatus.CANCELLING,
                Run.updated_at < cutoff,
                Run.deleted_at.is_(None),
            )
        )
        .scalars()
        .all()
    )
    for run in stuck:
        run.status = RunStatus.CANCELLED
        run.finished_at = datetime.now(UTC)
        note = (
            f"Stopped: the worker did not acknowledge the cancellation within {window} minutes, "
            "so the run was closed by the maintenance sweep. Any rows already written to the "
            "destination are still there."
        )
        combined = "\n".join([run.logs, note]) if run.logs else note
        run.logs = bound_run_logs(combined)
        # This path writes cancelled directly. A wake-up attached only to
        # complete_run / fail_run would miss it (core#1765 Part C).
        from datanika.services.downstream_starter import note_terminal_run

        note_terminal_run(session, run)
    session.flush()
    return len(stuck)


def reap_runs_whose_heartbeat_stopped(
    session: Session, *, stale_after: timedelta | None = None
) -> int:
    """Fail a running run whose worker stopped writing ``heartbeat_at`` (core#1764).

    A redelivered message no longer restarts a running row, so a dead worker would
    otherwise leave it running forever and block the node's later automatic starts.
    The message says the worker stopped, that rows already written are still in the
    destination, and that nothing was restarted. A NULL heartbeat is not a stopped
    one.
    """
    window = HEARTBEAT_STALE_AFTER if stale_after is None else stale_after
    cutoff = datetime.now(UTC) - window
    stuck = session.execute(
        select(Run.id, Run.org_id).where(
            Run.status == RunStatus.RUNNING,
            Run.heartbeat_at.is_not(None),
            Run.heartbeat_at < cutoff,
            Run.deleted_at.is_(None),
        )
    ).all()
    # The SELECT and the write are not one statement. A run can finish in that
    # gap, and fail_run would then rewrite SUCCESS because it only refuses a
    # cancel. Claim the row with the same predicate, and announce only that claim.
    claimed = 0
    logs = bound_run_logs(WORKER_STOPPED)
    for run_id, org_id in stuck:
        result = session.execute(
            update(Run)
            .where(
                Run.id == run_id,
                Run.org_id == org_id,
                Run.status == RunStatus.RUNNING,
                Run.heartbeat_at.is_not(None),
                Run.heartbeat_at < cutoff,
                Run.deleted_at.is_(None),
            )
            .values(
                status=RunStatus.FAILED,
                finished_at=datetime.now(UTC),
                error_message=WORKER_STOPPED,
                logs=logs,
                updated_at=datetime.now(UTC),
            )
            .execution_options(synchronize_session=False)
        )
        if result.rowcount != 1:
            continue
        claimed += 1
        # The claim above does not refresh the identity map. Re-read by id and
        # org: a bare session.get(Run, run_id) is another tenant's row until the
        # org is in the statement (core#732).
        run = session.execute(
            select(Run)
            .where(Run.id == run_id, Run.org_id == org_id)
            .execution_options(populate_existing=True)
        ).scalar_one_or_none()
        if run is None:
            continue
        from datanika.hooks import announce
        from datanika.services.downstream_starter import note_terminal_run

        note_terminal_run(session, run)
        announce(
            "run.failed",
            session=session,
            org_id=run.org_id,
            run_id=run.id,
            status=RunStatus.FAILED.value,
            error_message=WORKER_STOPPED,
            target_type=getattr(run.target_type, "value", run.target_type),
            target_id=run.target_id,
        )
    return claimed


def _extract_run_id(dirname: str) -> int | None:
    """Extract run_id from a dlt pipeline directory name like 'pipeline_5_run_42'."""
    parts = dirname.rsplit("_run_", 1)
    if len(parts) == 2:
        try:
            return int(parts[1])
        except ValueError:
            pass
    return None


def cleanup_dbt_targets(projects_dir: str, max_age_hours: int = 48) -> int:
    """Remove dbt target/ directories older than max_age_hours.

    Returns count of removed directories.
    """
    if not os.path.isdir(projects_dir):
        return 0

    cutoff = time.time() - (max_age_hours * 3600)
    removed = 0

    for tenant_dir in Path(projects_dir).glob("tenant_*/target"):
        if tenant_dir.is_dir() and tenant_dir.stat().st_mtime < cutoff:
            shutil.rmtree(tenant_dir, ignore_errors=True)
            logger.info("Removed stale dbt target: %s", tenant_dir)
            removed += 1

    return removed


def cleanup_orphaned_archives(session: Session, uploads_dir: str) -> int:
    """Remove archive files for soft-deleted UploadedFile records.

    Returns count of removed files.

    ``uploads_dir`` was accepted and never read until core#712. That mattered:
    rows written with the default relative ``FILE_UPLOADS_DIR`` name a location
    relative to the *web tier's* working directory, while this sweep runs in
    ``beat``. ``os.path.isfile`` answered False for every one of them, the loop
    skipped, and the function returned ``0`` — indistinguishable from a volume
    with nothing to reclaim. A deleted upload's bytes stayed on disk for the life
    of the volume, on a box whose disk pressure has its own prune script.
    Resolving against ``uploads_dir`` fixes the existing rows in place, so no
    data migration is needed.
    """
    deleted_files = (
        session.execute(select(UploadedFile).where(UploadedFile.deleted_at.is_not(None)))
        .scalars()
        .all()
    )

    removed = 0
    for record in deleted_files:
        if not record.archive_path:
            continue
        archive_path = resolve_archive_path(record.archive_path, uploads_dir)
        if os.path.isfile(archive_path):
            os.remove(archive_path)
            logger.info("Removed orphaned archive: %s", archive_path)
            removed += 1

    return removed
