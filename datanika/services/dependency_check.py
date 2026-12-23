"""Whether a run may start, must wait, or fails on this check.

SPEC_DBT_PROJECT_AND_DOWNSTREAM, "Decision — how long a run waits".
Every direct edge is read, and the first line that applies is the whole answer.
"""

import json
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta

from sqlalchemy import select
from sqlalchemy.orm import Session

from datanika.models.dependency import Dependency, NodeType
from datanika.models.pipeline import Pipeline
from datanika.models.run import Run, RunStatus
from datanika.models.transformation import Transformation
from datanika.models.upload import Upload
from datanika.services.dependency_service import DependencyService

SHORT_WAIT = timedelta(minutes=5)
LONG_WAIT = timedelta(minutes=60)

_IN_PROGRESS = (RunStatus.PENDING, RunStatus.RUNNING, RunStatus.CANCELLING)
_NODE_MODELS = {
    NodeType.UPLOAD: Upload,
    NodeType.TRANSFORMATION: Transformation,
    NodeType.PIPELINE: Pipeline,
}
_REMOVED = {
    NodeType.UPLOAD: "removed upload",
    NodeType.TRANSFORMATION: "removed transformation",
    NodeType.PIPELINE: "removed pipeline",
}


@dataclass
class DependencyCheckResult:
    satisfied: bool
    unsatisfied_nodes: list[str] = field(default_factory=list)
    decision: str = "proceed"
    waiting_names: list[str] = field(default_factory=list)
    waiting_until: datetime | None = None
    fail_name: str | None = None
    fail_run_id: int | None = None
    fail_kind: str | None = None
    deadline: datetime | None = None
    first_unsatisfied_at: datetime | None = None
    first_in_progress_at: datetime | None = None


def _as_utc(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def _deps(dep_service: DependencyService | None) -> DependencyService:
    if dep_service is not None:
        return dep_service
    # get_upstream only reads the edge table. The services are not asked to
    # decrypt anything, so a throwaway key is enough when the caller has none.
    from cryptography.fernet import Fernet

    from datanika.services.connection_service import ConnectionService
    from datanika.services.encryption import EncryptionService
    from datanika.services.pipeline_service import PipelineService
    from datanika.services.transformation_service import TransformationService
    from datanika.services.upload_service import UploadService

    encryption = EncryptionService(Fernet.generate_key().decode())
    return DependencyService(
        UploadService(ConnectionService(encryption)),
        TransformationService(),
        PipelineService(),
    )


def _entity_name(session: Session, org_id: int, node_type: NodeType, node_id: int) -> str:
    model = _NODE_MODELS.get(node_type)
    if model is None:
        return "removed upstream"
    row = session.execute(
        select(model).where(
            model.id == node_id,
            model.org_id == org_id,
            model.deleted_at.is_(None),
        )
    ).scalar_one_or_none()
    name = getattr(row, "name", None) if row is not None else None
    if not name or not str(name).strip():
        return _REMOVED.get(node_type, "removed upstream")
    return str(name)


def _window_start(edge: Dependency, now: datetime) -> datetime | None:
    if edge.check_timeframe_value is None:
        return None
    if edge.check_timeframe_unit == "hours":
        return now - timedelta(hours=edge.check_timeframe_value)
    return now - timedelta(minutes=edge.check_timeframe_value)


def _latest(runs: list[Run]) -> Run | None:
    if not runs:
        return None

    def key(run: Run) -> tuple:
        finished = _as_utc(run.finished_at)
        # A null finish is earlier than every timestamp. The higher id breaks a tie.
        return (finished is not None, finished or datetime.min.replace(tzinfo=UTC), run.id)

    return max(runs, key=key)


def _earliest_start(runs: list[Run]) -> datetime | None:
    stamps = [_as_utc(run.started_at) for run in runs if run.started_at is not None]
    if not stamps:
        return None
    return min(stamps)


def _live_runs(session: Session, org_id: int, edge: Dependency) -> list[Run]:
    return list(
        session.execute(
            select(Run).where(
                Run.org_id == org_id,
                Run.target_type == edge.upstream_type,
                Run.target_id == edge.upstream_id,
                Run.deleted_at.is_(None),
            )
        )
        .scalars()
        .all()
    )


def _fail(
    name: str,
    kind: str,
    run_id: int | None,
    deadline: datetime | None,
    unsatisfied_at: datetime | None,
    in_progress_at: datetime | None,
) -> DependencyCheckResult:
    return DependencyCheckResult(
        satisfied=False,
        unsatisfied_nodes=[name],
        decision="fail",
        fail_name=name,
        fail_run_id=run_id,
        fail_kind=kind,
        deadline=deadline,
        first_unsatisfied_at=unsatisfied_at,
        first_in_progress_at=in_progress_at,
    )


def _wait(
    names: list[str],
    until: datetime,
    unsatisfied_at: datetime,
    in_progress_at: datetime | None,
) -> DependencyCheckResult:
    return DependencyCheckResult(
        satisfied=False,
        unsatisfied_nodes=list(names),
        decision="wait",
        waiting_names=list(names),
        waiting_until=until,
        deadline=until,
        first_unsatisfied_at=unsatisfied_at,
        first_in_progress_at=in_progress_at,
    )


def check_upstream_dependencies(
    session: Session,
    org_id: int,
    target_type: NodeType,
    target_id: int,
    dep_service: DependencyService | None = None,
    now: datetime | None = None,
    *,
    first_unsatisfied_at: datetime | None = None,
    first_in_progress_at: datetime | None = None,
) -> DependencyCheckResult:
    """Apply the four lines. ``satisfied`` is true only when the run may proceed."""
    service = _deps(dep_service)
    moment = _as_utc(now) or datetime.now(UTC)
    unsatisfied_at = _as_utc(first_unsatisfied_at)
    in_progress_at = _as_utc(first_in_progress_at)

    edges = sorted(
        service.get_upstream(session, org_id, target_type, target_id),
        key=lambda edge: edge.id,
    )
    edges = [
        edge
        for edge in edges
        if not (edge.upstream_type == target_type and edge.upstream_id == target_id)
    ]

    rows: list[tuple[Dependency, list[Run], list[Run], str]] = []
    for edge in edges:
        runs = _live_runs(session, org_id, edge)
        working = [run for run in runs if run.status in _IN_PROGRESS]
        rows.append(
            (
                edge,
                runs,
                working,
                _entity_name(session, org_id, edge.upstream_type, edge.upstream_id),
            )
        )

    if any(working for _edge, _runs, working, _name in rows):
        if unsatisfied_at is None:
            unsatisfied_at = moment
        if in_progress_at is None:
            in_progress_at = moment
        deadline = in_progress_at + LONG_WAIT
        names = [name for _edge, _runs, working, name in rows if working]
        if moment >= deadline:
            # Earliest start, nulls last, then the lower edge id.
            chosen = min(
                ((edge, working, name) for edge, _runs, working, name in rows if working),
                key=lambda item: (
                    _earliest_start(item[1]) is None,
                    _earliest_start(item[1]) or datetime.max.replace(tzinfo=UTC),
                    item[0].id,
                ),
            )
            return _fail(chosen[2], "still_running", None, deadline, unsatisfied_at, in_progress_at)
        return _wait(names, deadline, unsatisfied_at, in_progress_at)

    line2: list[tuple[Dependency, Run, str]] = []
    line3: list[tuple[Dependency, str]] = []
    for edge, runs, _working, name in rows:
        cutoff = _window_start(edge, moment)
        if cutoff is None:
            continue
        satisfied = any(
            run.status == RunStatus.SUCCESS
            and _as_utc(run.finished_at) is not None
            and _as_utc(run.finished_at) >= cutoff
            for run in runs
        )
        if satisfied:
            continue
        latest = _latest(runs)
        if latest is not None and latest.status in (RunStatus.FAILED, RunStatus.CANCELLED):
            line2.append((edge, latest, name))
        else:
            line3.append((edge, name))

    if line2:
        if unsatisfied_at is None:
            unsatisfied_at = moment
        _chosen_edge, chosen_run, chosen_name = min(
            line2,
            key=lambda item: (
                _as_utc(item[1].finished_at) is not None,
                _as_utc(item[1].finished_at) or datetime.min.replace(tzinfo=UTC),
                item[0].id,
            ),
        )
        kind = "cancelled" if chosen_run.status == RunStatus.CANCELLED else "failed"
        return _fail(chosen_name, kind, chosen_run.id, None, unsatisfied_at, in_progress_at)

    if line3:
        if unsatisfied_at is None:
            unsatisfied_at = moment
        deadline = unsatisfied_at + SHORT_WAIT
        if moment >= deadline:
            return _fail(
                line3[0][1], "not_in_window", None, deadline, unsatisfied_at, in_progress_at
            )
        names = [name for _edge, name in line3]
        return _wait(names, deadline, unsatisfied_at, in_progress_at)

    return DependencyCheckResult(
        satisfied=True,
        decision="proceed",
        first_unsatisfied_at=unsatisfied_at,
        first_in_progress_at=in_progress_at,
    )


def public_waiting(run) -> tuple[list[str], datetime | None]:
    """Names and deadline already stored for a pending run. Empty means null."""
    if getattr(run, "status", None) != RunStatus.PENDING:
        return [], None
    raw = getattr(run, "dep_waiting_for", None)
    if not raw:
        return [], None
    try:
        names = json.loads(raw)
    except json.JSONDecodeError:
        return [], None
    if not isinstance(names, list) or not names:
        return [], None
    until = _as_utc(getattr(run, "dep_waiting_until", None))
    if until is None:
        return [], None
    return [str(name) for name in names], until
