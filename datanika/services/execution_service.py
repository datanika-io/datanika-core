"""Execution service — run lifecycle management."""

import logging
from contextvars import ContextVar, Token
from datetime import UTC, datetime
from typing import NamedTuple

from sqlalchemy import func, select, update
from sqlalchemy.orm import Session, aliased

from datanika.models.dependency import NodeType
from datanika.models.run import (
    CANCEL_REQUESTED_RUN_STATUSES,
    CANCELLABLE_RUN_STATUSES,
    TERMINAL_RUN_STATUSES,
    Run,
    RunStatus,
)
from datanika.models.upload import Upload
from datanika.models.user import MemberRole
from datanika.services.authorization import assert_org_role

logger = logging.getLogger(__name__)

#: The decrypted connection configs of the run this context is executing (core#1460).
_RUN_CONNECTION_CONFIGS: ContextVar[tuple[dict, ...]] = ContextVar(
    "datanika_run_connection_configs", default=()
)


def hold_run_secrets(*configs) -> Token:
    """Name the connection configs whose secrets this run's stored text must never carry.

    A task calls this as soon as it has decrypted a connection, and hands the token to
    :func:`release_run_secrets` in its ``finally``. From then on
    :meth:`ExecutionService.complete_run`, :meth:`~ExecutionService.fail_run` and
    :meth:`~ExecutionService.append_logs` store their text through
    :func:`~datanika.services.connection_service.redact_run_text`. The redaction happens where the
    text is stored, so a new call site in a task is covered without anyone remembering it;
    ``tests/test_services/test_run_text_redaction.py`` checks that every task which reads a
    connection config holds it.
    """
    held = tuple(config for config in configs if isinstance(config, dict))
    return _RUN_CONNECTION_CONFIGS.set(_RUN_CONNECTION_CONFIGS.get() + held)


def release_run_secrets(token: Token) -> None:
    _RUN_CONNECTION_CONFIGS.reset(token)


def _storable(text: str | None) -> str | None:
    configs = _RUN_CONNECTION_CONFIGS.get()
    if not configs or not text:
        return text
    from datanika.services.connection_service import redact_run_text

    return redact_run_text(text, configs)


#: UTF-8 bytes stored on ``runs.logs`` (core#1196). The issue names the marker
#: and that the tail survives; it does not name this number. 256 KiB leaves a
#: normal dbt or dlt log whole and stops a retry loop from growing the row.
RUN_LOG_MAX_BYTES = 256 * 1024


def bound_run_logs(text: str | None) -> str | None:
    """Return ``text`` at or under the cap; otherwise drop the middle.

    The tail is the error. ``N`` in ``… [truncated, N further bytes]`` is the
    number of UTF-8 bytes omitted, not the original size. A fitting value is
    returned unchanged, so a normal run stays byte-identical.
    """
    if not text:
        return text
    raw = text.encode("utf-8")
    if len(raw) <= RUN_LOG_MAX_BYTES:
        return text
    widest = f"… [truncated, {len(raw)} further bytes]".encode()
    budget = RUN_LOG_MAX_BYTES - len(widest)
    head = _utf8_prefix(raw, budget // 2)
    tail = _utf8_suffix(raw, budget - len(head))
    omitted = len(raw) - len(head) - len(tail)
    marker = f"… [truncated, {omitted} further bytes]".encode()
    return (head + marker + tail).decode()


def _utf8_prefix(raw: bytes, n: int) -> bytes:
    """At most ``n`` bytes, ending on a codepoint boundary."""
    if n >= len(raw):
        return raw
    if n <= 0:
        return b""
    cut = raw[:n]
    while cut and (cut[-1] & 0xC0) == 0x80:
        cut = cut[:-1]
    if cut and (cut[-1] & 0xC0) == 0xC0:
        cut = cut[:-1]
    return cut


def _utf8_suffix(raw: bytes, n: int) -> bytes:
    """At most ``n`` bytes, starting on a codepoint boundary."""
    if n >= len(raw):
        return raw
    if n <= 0:
        return b""
    cut = raw[-n:]
    while cut and (cut[0] & 0xC0) == 0x80:
        cut = cut[1:]
    return cut


def get_org_run(session: Session, org_id: int, run_id: int) -> Run | None:
    """Resolve a run *within* an org — the single definition of ownership.

    Every read of a `Run` goes through here (#732). A bare
    `session.get(Run, run_id)` returns whichever tenant's row happens to carry
    that primary key, and run ids are small sequential integers.

    The defect this closes was not a live gap: the `/api/v1` run routes already
    resolved through this predicate before calling a mutator, so no
    user-supplied id reached one unscoped. It was that the mutators below
    *took a run_id with no org_id at all* — so a future route calling one
    directly would have been unscoped by default rather than by mistake, and
    nothing would have said so. `tests/test_security/test_tenant_fk_boundary.py`
    fails the build if a tenant-owned model is resolved without an org filter
    anywhere under `datanika/`.
    """
    stmt = select(Run).where(Run.id == run_id, Run.org_id == org_id)
    return session.execute(stmt).scalar_one_or_none()


def is_cancelled(run: Run) -> bool:
    """Has a stop been requested for this run, in either of the two forms it takes?

    core#657. ``POST /api/v1/runs/{id}/cancel`` returned 200 with ``status: cancelled``
    while the worker ran on and then called ``complete_run``, which set ``SUCCESS``
    unconditionally. So the cancellation was cosmetic and transient: the row flipped back,
    and a caller who re-read it saw its own cancellation undone.

    ⚠️ ``==``, not ``is``. ``RunStatus`` is a ``StrEnum``, so a member and its string value
    compare equal; identity would silently stop matching if this column ever round-trips as
    a bare string, and it would fail *open* — back to overwriting.

    🚨 Deliberately only the two cancel statuses. Whether a terminal ``SUCCESS`` or ``FAILED``
    should also be write-once is a real question — ``append_logs`` exists because post-completion
    work must not change status — but it is a wider contract change across call sites this
    did not audit, and core#657 AC2 asks for this one. Pinned by
    ``TestTheGuardIsNarrow::test_a_success_run_is_not_protected_by_this_change``.

    ``CANCELLING`` joins ``CANCELLED`` here (`SPEC_RUN_CANCELLATION` §3): both mean the user has
    asked to stop, and neither may be overwritten by an ordinary outcome. They differ only in
    whether the worker has confirmed, which is :func:`_settle`'s job rather than this predicate's.
    """
    return run.status in CANCEL_REQUESTED_RUN_STATUSES


#: What a run that never reached its engine records, beside ``rows_loaded = 0`` (core#657 §7 2a).
CANCELLED_BEFORE_START_LOG = (
    "Cancelled before it started: the engine never ran, so nothing was read from the source "
    "and nothing was written to the destination."
)


def _transition_unless_cancelled(session: Session, org_id: int, run: Run, **values) -> bool:
    """Write a lifecycle transition IN THE DATABASE, refusing to overwrite ``CANCELLED``.

    core#657, measured 2026-09-16. The guards used to read ``run.status`` off ``run =
    get_org_run(session, ...)``, an ORM ``SELECT`` — which does **not** overwrite the loaded
    attributes of an instance already in the session's identity map. Every task holds such an
    instance across its engine call, so a cancel committed by the API's own session never reached
    the worker's guard: ``complete_run`` read its stale ``RUNNING`` and wrote ``SUCCESS`` over the
    cancellation, ``fail_run`` wrote ``FAILED`` and paged, and ``start_run`` started a run cancelled
    while ``PENDING``. Two-session probe: ``success`` / ``failed`` / ``running``; the same sequence
    with no reference held preserved ``cancelled``, which is what attributes it to the identity map.

    So the predicate lives in the ``UPDATE`` (``… AND status <> 'CANCELLED'``). It reads the row as
    it is at write time: no stale read, and no gap between a read and a write for a cancel to land
    in. The instance is refreshed afterwards so the caller's object agrees with the row.

    Returns whether this call wrote the transition. ``False`` means the run was cancelled.
    """
    # FAILED joins the cancel statuses here, and SUCCESS does not. A sweep can
    # fail a running row while its worker is still inside the engine, and that
    # worker must not write SUCCESS or a second failure over the swept row.
    # fail_run still overwrites SUCCESS: that contract is pinned on purpose.
    refused = (*CANCEL_REQUESTED_RUN_STATUSES, RunStatus.FAILED)
    result = session.execute(
        update(Run)
        .where(
            Run.id == run.id,
            Run.org_id == org_id,
            Run.status.not_in(refused),
        )
        .values(**values)
        .execution_options(synchronize_session=False)
    )
    session.refresh(run, attribute_names=list(values))
    return result.rowcount == 1


def _settle(session: Session, org_id: int, run: Run, **values) -> bool:
    """Finish a run: its own outcome, or ``CANCELLED`` if a stop was asked for first.

    ``SPEC_RUN_CANCELLATION`` §3: *a run that was asked to stop ends `cancelled`, even if the work
    happened to complete first.* Reporting `success` because we lost the race tells the user their
    cancel did nothing, which is core#657's bug with better timing. What the run actually did is
    still described honestly by ``rows_loaded`` and ``logs``, which the caller writes either way.

    Two statements rather than one, because they are two different transitions and only the first
    is conditional on *not* having been cancelled:

    1. the ordinary outcome, refused when a stop was requested
       (:func:`_transition_unless_cancelled`);
    2. failing that, ``CANCELLING`` → ``CANCELLED``, which is the worker confirming the stop.

    ⚠️ ``finished_at`` is stamped **here**, when the run reaches a terminal status — never when the
    cancel was *requested* (§1b). A duration derived from a request-time stamp is wrong for exactly
    the runs a user cares most about.

    Returns whether the ordinary outcome was written.
    """
    if _transition_unless_cancelled(session, org_id, run, **values):
        return True
    session.execute(
        update(Run)
        .where(Run.id == run.id, Run.org_id == org_id, Run.status == RunStatus.CANCELLING)
        .values(status=RunStatus.CANCELLED, finished_at=datetime.now(UTC))
        .execution_options(synchronize_session=False)
    )
    session.refresh(run, attribute_names=["status", "finished_at"])
    return False


def _db_status(session: Session, org_id: int, run_id: int) -> RunStatus | None:
    """Read status from the row, not from a possibly stale identity-map instance."""
    return session.execute(
        select(Run.status).where(Run.id == run_id, Run.org_id == org_id)
    ).scalar_one_or_none()


def _became_terminal(prior: RunStatus | None, wrote: bool, status: RunStatus) -> bool:
    """True when this call is the first terminal notice for the run.

    A pending cancel and the reaper already write ``cancelled`` and notify.
    The worker that later confirms that cancel must not notify again.

    A running cancel writes ``cancelling`` and does not notify. The worker
    confirmation is the first terminal notice. The status read before settle
    can still be ``running`` if the cancel commits after that read.
    """
    if wrote:
        return True
    if status != RunStatus.CANCELLED:
        return False
    return prior in (RunStatus.CANCELLING, RunStatus.RUNNING)


class UploadClaim(NamedTuple):
    """What one call of :meth:`ExecutionService.start_exclusive_upload_run` did.

    ``proceed`` is true only when this call moved the row from pending to
    running. ``busy_run_id`` is another run of the same upload that already
    holds the cursor. Both false means this delivery does nothing: the run
    was already running or already finished, or a stop was requested.
    """

    proceed: bool
    busy_run_id: int | None = None


class ExecutionService:
    def create_run(
        self,
        session: Session,
        org_id: int,
        target_type: NodeType,
        target_id: int,
        caused_by_run_id: int | None = None,
    ) -> Run:
        run = Run(
            org_id=org_id,
            target_type=target_type,
            target_id=target_id,
            status=RunStatus.PENDING,
            caused_by_run_id=caused_by_run_id,
        )
        session.add(run)
        session.flush()
        return run

    def create_requested_run(
        self,
        session: Session,
        org_id: int,
        target_type: NodeType,
        target_id: int,
        *,
        actor_user_id: int,
    ) -> Run:
        """A run a MEMBER asked for -- the Run button or a REST trigger (core#681).

        `SPEC_SERVICE_AUTHORIZATION` §1 puts `run_upload` and `run_pipeline` at `editor`; running a
        transformation is the same act, and §2's rule gives it the same threshold. Enforced here so
        the Reflex handlers and the REST triggers inherit one check (§4).

        ⚠️ The scheduler does not come through here. It is not a member and has no actor, so it
        keeps :meth:`create_run`; giving that method an actor would either fail every scheduled run
        closed or invent an actor, and both are wrong.
        """
        assert_org_role(
            session,
            org_id,
            actor_user_id,
            required=MemberRole.EDITOR,
            operation=f"run_{target_type.value}",
        )
        return self.create_run(session, org_id, target_type, target_id)

    def start_run(self, session: Session, org_id: int, run_id: int) -> Run | None:
        """Claim a pending run.

        Returns the run when this call moved it to ``running``, and when a stop
        was already requested (the caller then records that and does not start
        the engine). Returns ``None`` when the run is missing, already running,
        or already finished: a redelivered message must not start it again
        (core#1764).
        """
        run = get_org_run(session, org_id, run_id)
        if run is None:
            return None
        # Pending only. ``_transition_unless_cancelled`` would also rewrite a
        # running or finished row, which is how a redelivery started the engine
        # a second time. A stop requested while pending still matches nothing
        # here, and the refresh below hands that row back unchanged.
        now = datetime.now(UTC)
        result = session.execute(
            update(Run)
            .where(
                Run.id == run.id,
                Run.org_id == org_id,
                Run.status == RunStatus.PENDING,
            )
            .values(status=RunStatus.RUNNING, started_at=now, heartbeat_at=now)
            .execution_options(synchronize_session=False)
        )
        session.refresh(run, attribute_names=["status", "started_at", "heartbeat_at"])
        if result.rowcount == 1:
            return run
        if run.status in CANCEL_REQUESTED_RUN_STATUSES:
            return run
        return None

    def touch_heartbeat(self, session: Session, org_id: int, run_id: int) -> None:
        """Record that the worker which claimed ``run_id`` is still in its engine call.

        A row that is not ``running`` is left alone, so a tick that lands after
        the run finished does not rewrite a terminal row.
        """
        session.execute(
            update(Run)
            .where(
                Run.id == run_id,
                Run.org_id == org_id,
                Run.status == RunStatus.RUNNING,
            )
            .values(heartbeat_at=datetime.now(UTC))
            .execution_options(synchronize_session=False)
        )
        session.flush()

    def start_exclusive_upload_run(
        self, session: Session, org_id: int, run_id: int, upload_id: int
    ) -> UploadClaim:
        """Start a run of an incremental upload unless another run of it is running (core#1404).

        ``SPEC_INCREMENTAL_UPLOADS`` §2.4. An incremental upload's runs share one cursor, so two of
        them extracting at once would both read past the same value and both land the same rows.

        ``proceed`` is true only when this call moved the row from pending to running. A
        redelivery of the same run finds it already running or finished and does not proceed
        (core#1764). ``busy_run_id`` is a different run of this upload, and this run stays
        ``PENDING``. The caller commits.

        🚨 **The row lock on the upload is the guarantee, not the ``NOT EXISTS``.** Two claims whose
        ``UPDATE``s overlap each read the committed state from before either wrote, so each finds no
        run in progress and both start. Locking the upload first makes the second claim wait until
        the first commits, and its ``UPDATE`` then reads the first run as running.
        ``tests/test_tasks/test_incremental_upload_runs_do_not_overlap.py`` holds a claim
        uncommitted and asserts the second one waits. SQLite ignores ``FOR UPDATE``, and serialises
        writers instead.

        ⚠️ **No timeout decides that a run is stale.** A heartbeat measures whether the worker is
        still alive, not how long the run has taken. A running row whose ``heartbeat_at`` is NULL
        was started by code that does not write one, and nothing here fails it for being old. A
        long, healthy run keeps its heartbeat and is not joined by a second one.
        """
        run = get_org_run(session, org_id, run_id)
        if run is None:
            return UploadClaim(proceed=False)
        other = aliased(Run)
        in_progress = select(other.id).where(
            other.org_id == org_id,
            other.target_type == NodeType.UPLOAD,
            other.target_id == upload_id,
            other.status == RunStatus.RUNNING,
            other.id != run_id,
        )
        session.execute(
            select(Upload.id)
            .where(Upload.id == upload_id, Upload.org_id == org_id)
            .with_for_update()
        )
        # A run in progress can finish between the refused UPDATE and the read of its id, so the
        # claim is retried rather than reporting a run that no longer holds the cursor.
        for _attempt in range(3):
            now = datetime.now(UTC)
            started = session.execute(
                update(Run)
                .where(
                    Run.id == run_id,
                    Run.org_id == org_id,
                    Run.status == RunStatus.PENDING,
                    ~in_progress.exists(),
                )
                .values(status=RunStatus.RUNNING, started_at=now, heartbeat_at=now)
                .execution_options(synchronize_session=False)
            )
            session.refresh(run, attribute_names=["status", "started_at", "heartbeat_at"])
            if started.rowcount == 1:
                return UploadClaim(proceed=True)
            if run.status != RunStatus.PENDING:
                # Already running, finished, or a stop was requested. Not another run.
                return UploadClaim(proceed=False)
            busy = session.execute(in_progress.order_by(other.id).limit(1)).scalar_one_or_none()
            if busy is not None:
                return UploadClaim(proceed=False, busy_run_id=busy)
        return UploadClaim(proceed=False)

    def is_cancelled_now(self, session: Session, org_id: int, run_id: int) -> bool:
        """Is the run cancelled, read from the DATABASE — never from the session's identity map?

        core#657 §7 2a, the pre-flight checkpoint. A column ``SELECT`` returns the row's current
        value; ``get_org_run(...).status`` returns whatever this session loaded earlier, which is
        exactly the reading that never saw a cancel (see ``_transition_unless_cancelled``).
        """
        status = session.execute(
            select(Run.status).where(Run.id == run_id, Run.org_id == org_id)
        ).scalar_one_or_none()
        return status in CANCEL_REQUESTED_RUN_STATUSES

    def skip_if_cancelled(self, session: Session, org_id: int, run_id: int) -> bool:
        """The pre-flight checkpoint (``SPEC_RUN_CANCELLATION`` §7 **2a**, not 2b).

        ``True`` means the caller must not invoke its engine. The run then records what actually
        happened — ``rows_loaded = 0`` and a log line saying the engine never ran — which is a
        measurement, not an unknown. Its status is already ``CANCELLED`` and stays so.

        ⚠️ This stops a run that has not reached its engine. It is the pre-flight checkpoint.
        The mid-flight stop is ``stop_further_chunks``, which drops a dlt chunk that arrives
        after the cancel is visible and keeps rows already written. A dbt invoke already in
        progress is still one call and finishes. Do not rename this method and call that the
        mid-flight stop. ``revoke(terminate=True)`` stays out (§6).
        """
        if not self.is_cancelled_now(session, org_id, run_id):
            return False
        self.complete_run(session, org_id, run_id, rows_loaded=0, logs=CANCELLED_BEFORE_START_LOG)
        return True

    def complete_run(
        self,
        session: Session,
        org_id: int,
        run_id: int,
        # `None` = not measured, and it is NOT zero (core#1170 AC3). `rows_loaded` is
        # `Mapped[int | None]` for exactly this reason; `_extract_rows_loaded` returns
        # `None` when it cannot read dlt's trace, and coercing it here would put the
        # conflation back one call later.
        rows_loaded: int | None,
        logs: str,
        bytes_processed: int | None = None,
    ) -> Run | None:
        """Finish a run.

        ``bytes_processed`` is optional because only *ingestion* runs have one
        (core#912). A dbt model run and a transformation run read no source and
        produce no byte count, so their rows stay NULL — which is the honest
        value, and distinguishable from a measured zero.
        """
        run = get_org_run(session, org_id, run_id)
        if run is None:
            return None
        # core#657 AC2. Only `status` and `finished_at` are withheld -- they are the
        # cancellation's own record. The observational fields below are still written:
        # they are the evidence of what the worker did before it was told to stop, and
        # AC3 asks the product to say what happened to partially-loaded data.
        #
        # 🔴 Written as a compare-and-set in the database (core#657, 2026-09-16). The previous
        # `if not is_cancelled(run)` read this session's identity map, which in every task still
        # held the RUNNING loaded before the engine call, so a cancel committed by the API was
        # overwritten with SUCCESS. See `_transition_unless_cancelled`.
        #
        # This method emits no hook: `run.*_completed` is announced by the TASKS, with the run's
        # real status read at that point (AC4, `announce_completion`).
        prior = _db_status(session, org_id, run.id)
        wrote = _settle(
            session, org_id, run, status=RunStatus.SUCCESS, finished_at=datetime.now(UTC)
        )
        if not wrote and run.status == RunStatus.FAILED:
            return run
        run.rows_loaded = rows_loaded
        run.logs = bound_run_logs(_storable(logs))
        if bytes_processed is not None:
            run.bytes_processed = bytes_processed
        session.flush()
        if _became_terminal(prior, wrote, run.status):
            from datanika.services.downstream_starter import note_terminal_run

            note_terminal_run(session, run)
        return run

    def fail_run(
        self,
        session: Session,
        org_id: int,
        run_id: int,
        error_message: str,
        logs: str,
        *,
        preserve_cancelled_record: bool = False,
        require_pending: bool = False,
        announce_failure: bool = True,
    ) -> Run | None:
        run = get_org_run(session, org_id, run_id)
        if run is None:
            return None
        # core#1460: redacted once, here, so the stored row and every notification announced from
        # it below carry the same text.
        error_message = _storable(error_message)
        logs = bound_run_logs(_storable(logs))
        prior = _db_status(session, org_id, run.id)
        if require_pending:
            # A wake can claim the row after this check decided fail. The
            # write has to refuse a row that is no longer pending.
            claimed = session.execute(
                update(Run)
                .where(
                    Run.id == run.id,
                    Run.org_id == org_id,
                    Run.status == RunStatus.PENDING,
                )
                .values(
                    status=RunStatus.FAILED,
                    finished_at=datetime.now(UTC),
                    dep_waiting_for=None,
                    dep_waiting_until=None,
                )
                .execution_options(synchronize_session=False)
            )
            session.refresh(run)
            if claimed.rowcount != 1:
                # This call did not write the failure. Callers that announce
                # later must not treat the returned row as their own write.
                return None
            wrote = True
            cancelled = False
        else:
            # core#657 AC2, same shape as `complete_run`: the error is recorded, the terminal
            # CANCELLED is not overwritten — decided in the database, and the announce below follows
            # what THIS write did rather than a second read that a cancel could land between.
            cancelled = not _settle(
                session, org_id, run, status=RunStatus.FAILED, finished_at=datetime.now(UTC)
            )
            wrote = not cancelled
        # A swept FAILED is already announced. Leave its message, and do not
        # announce a second time. A cancel keeps the old observational write
        # unless the caller says the cancel record is the one to keep.
        if cancelled and (run.status == RunStatus.FAILED or preserve_cancelled_record):
            return run
        run.error_message = error_message
        run.logs = logs
        session.flush()
        if _became_terminal(prior, wrote, run.status):
            from datanika.services.downstream_starter import note_terminal_run

            note_terminal_run(session, run)

        # A run the user cancelled that then errors is not a failure they need paging
        # about -- `run.failed` reaches Slack, email and in-app. Announcing here would
        # generate a false alarm out of the user's own cancellation.
        if cancelled:
            return run

        # A failed run has never produced a notification — Slack, email or
        # in-app. Both handlers already branch on `status == "failed"`, but
        # nothing ever sent that status, so the branch was unreachable
        # (core#465).
        #
        # Announced from here rather than from each task's failure path
        # because this is the one place every failure passes through: five
        # call sites today, two of which are not `except` blocks at all (a dbt
        # command failing, and upstream dependencies never being satisfied).
        # Adding calls to those paths is what the issue warned against; this
        # leaves them untouched and cannot be forgotten by a sixth caller.
        #
        # `announce`, not `emit`: no subscriber may veto a failure that has
        # already happened, and a broken notifier must not mask the real error
        # (core#456).
        if announce_failure:
            from datanika.hooks import announce

            announce(
                "run.failed",
                session=session,
                org_id=run.org_id,
                run_id=run.id,
                status=RunStatus.FAILED.value,
                error_message=error_message,
                target_type=getattr(run.target_type, "value", run.target_type),
                target_id=run.target_id,
            )
        return run

    def announce_completion(
        self, session: Session, org_id: int, run_id: int, event: str, **payload
    ) -> bool:
        """Announce a ``run.*_completed`` event carrying the run's REAL status.

        core#657 AC4. All three task call sites passed ``status="success"`` as a **hardcoded
        literal**, and a run the user CANCELLED still reaches them — nothing worker-side asks
        whether it was cancelled, so the work continues to its ordinary success path.

        The billing gate was never missing. ``datanika-cloud``'s ``billing/meter.py`` has gated
        on this field since cloud#84 (``_is_billable`` → ``status == "success"``) and its
        docstring anticipated this case exactly: *"`cancelled` is not billable either."* What it
        also recorded is the assumption it could not enforce from another repository — *"the
        `run.*_completed` events are announced solely from success paths"*. Cancellation made
        that false, so a correct gate was handed a falsehood and the user was charged for a run
        they stopped.

        Reading the status here rather than at each call site is the point: three literals is
        how a fourth arrives. Same reasoning as ``fail_run``'s announce, which lives in this
        service so a sixth caller cannot forget it.
        ``tests/test_services/test_cancelled_run_announces_its_real_status.py`` fails on a
        hardcoded status anywhere under ``datanika/tasks/``.

        Returns ``False`` without announcing when the run does not resolve within ``org_id`` —
        the tenancy predicate applies here as everywhere else.

        🚨 **It also refuses a run that has not finished** (`SPEC_RUN_CANCELLATION` §3). A
        ``run.*_completed`` event for a non-terminal run is a statement that is not true, and it
        is not harmless: cloud's ``BILLING_POLICY`` scores every non-terminal status ``False``,
        so announcing ``cancelling`` would meter **nothing** for a run whose partial data the
        user keeps — option (b), the cancel-to-avoid-billing hole D2 rejects by name.

        Every production path settles the run first (``complete_run`` / ``fail_run``, which turn
        ``CANCELLING`` into ``CANCELLED``), so this refuses nothing that happens today. It is
        here because *"a completion event cannot carry a non-terminal status"* was an assumption
        held in another repository's comments, and that is exactly the shape core#657 was: a
        correct gate handed a falsehood it could not check.
        """
        run = get_org_run(session, org_id, run_id)
        if run is None:
            return False
        if run.status not in TERMINAL_RUN_STATUSES:
            logger.warning(
                "Refusing to announce %s for run %s: status is %s, which is not terminal. "
                "A completion event must describe a run that finished.",
                event,
                run_id,
                getattr(run.status, "value", run.status),
            )
            return False

        from datanika.hooks import announce

        announce(
            event,
            session=session,
            org_id=org_id,
            run_id=run_id,
            status=getattr(run.status, "value", run.status),
            **payload,
        )
        return True

    def append_logs(self, session: Session, org_id: int, run_id: int, text: str) -> Run | None:
        """Add a line to a finished run's logs.

        For things that happen *after* the load completes and must not change
        its status — catalog sync is the case that motivated it (core#494).
        Swallowing that failure into the worker log alone kept a permanently
        broken feature invisible for as long as DuckDB had been a destination:
        the run row said success, Catalog stayed empty, and only SSH could
        connect the two.
        """
        run = get_org_run(session, org_id, run_id)
        if run is None:
            return None
        text = _storable(text)
        combined = f"{run.logs}\n{text}" if run.logs else text
        run.logs = bound_run_logs(combined)
        session.flush()
        return run

    def cancel_run(
        self, session: Session, org_id: int, run_id: int, *, actor_user_id: int
    ) -> Run | None:
        run = get_org_run(session, org_id, run_id)
        if run is None:
            return None
        # core#681: cancelling is the ordinary lifecycle, so `editor` (SPEC §2). §7.3: after the
        # org-scoped lookup, before the mutation.
        assert_org_role(
            session,
            org_id,
            actor_user_id,
            required=MemberRole.EDITOR,
            operation="cancel_run",
        )
        if run.status not in CANCELLABLE_RUN_STATUSES:
            return None
        # SPEC_RUN_CANCELLATION §3. A PENDING run has no worker, so the stop is complete the
        # moment it is recorded and the run is terminal immediately. A RUNNING run does have
        # one, and `cancelling` is the honest description until the worker confirms — see
        # `_settle`, and §3.1's reaper for the worker that never does.
        #
        # ⚠️ `finished_at` is NOT stamped here for a run that is still going (§1b). It is
        # stamped when the run reaches a terminal status. A second cancel is the same request
        # arriving twice: it is idempotent and still returns the run (§5.2), not a 409.
        if run.status == RunStatus.PENDING:
            run.status = RunStatus.CANCELLED
            run.finished_at = datetime.now(UTC)
            session.flush()
            # A pending cancel never reaches complete_run or fail_run, so the
            # starter and the wait wake-up would otherwise miss this ending.
            from datanika.services.downstream_starter import note_terminal_run

            note_terminal_run(session, run)
        elif run.status == RunStatus.RUNNING:
            run.status = RunStatus.CANCELLING
            session.flush()
        else:
            session.flush()
        return run

    def get_run(self, session: Session, org_id: int, run_id: int) -> Run | None:
        """The public reader. Kept as a method for its callers; one predicate."""
        return get_org_run(session, org_id, run_id)

    def latest_upload_catalog_verdicts(self, session: Session, org_id: int) -> list:
        """The most recent successful run of each upload, and what its catalogue sync found.

        Rows of ``(target_id, run_id, catalog_sync_verdict, catalog_sync_schema)``, one per upload
        with a successful run (core#1398). `/models` asks this on every load, so it selects four
        columns and never a run's logs. "Most recent" is the latest ``finished_at``, then the
        highest id.
        """
        ranked = (
            select(
                Run.target_id,
                Run.id.label("run_id"),
                Run.catalog_sync_verdict,
                Run.catalog_sync_schema,
                func.row_number()
                .over(
                    partition_by=Run.target_id,
                    order_by=(Run.finished_at.desc().nulls_last(), Run.id.desc()),
                )
                .label("recency"),
            )
            .where(
                Run.org_id == org_id,
                Run.target_type == NodeType.UPLOAD,
                Run.status == RunStatus.SUCCESS,
            )
            .subquery()
        )
        stmt = (
            select(
                ranked.c.target_id,
                ranked.c.run_id,
                ranked.c.catalog_sync_verdict,
                ranked.c.catalog_sync_schema,
            )
            .where(ranked.c.recency == 1)
            .order_by(ranked.c.target_id)
        )
        return list(session.execute(stmt).all())

    def list_runs(
        self,
        session: Session,
        org_id: int,
        target_type: NodeType | None = None,
        target_id: int | None = None,
        status: RunStatus | None = None,
        limit: int | None = None,
    ) -> list[Run]:
        stmt = select(Run).where(Run.org_id == org_id)

        if target_type is not None:
            stmt = stmt.where(Run.target_type == target_type)
        if target_id is not None:
            stmt = stmt.where(Run.target_id == target_id)
        if status is not None:
            stmt = stmt.where(Run.status == status)

        stmt = stmt.order_by(Run.created_at.desc())

        if limit is not None:
            stmt = stmt.limit(limit)

        return list(session.execute(stmt).scalars().all())
