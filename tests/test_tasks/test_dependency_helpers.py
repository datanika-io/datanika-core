"""TDD tests for dependency_helpers — Celery retry wrapper."""

from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock, patch

import pytest
from celery.exceptions import Ignore, MaxRetriesExceededError, Retry

from datanika.models.dependency import NodeType
from datanika.models.run import Run, RunStatus
from datanika.models.user import Organization
from datanika.services.dependency_check import DependencyCheckResult
from datanika.tasks.dependency_helpers import (
    DEPENDENCY_RETRY_COUNTDOWN,
    check_deps_or_retry,
)

_MOMENT = datetime(2026, 12, 23, 2, 0, tzinfo=UTC)


class _CommitProbe:
    """Counts commits. Close does not roll back; the assertion is the missing commit."""

    def __init__(self, inner):
        self._inner = inner
        self.commits = 0

    def commit(self):
        self.commits += 1
        self._inner.commit()

    def close(self):
        return None

    def __getattr__(self, name):
        return getattr(self._inner, name)


def _waiting(moment: datetime = _MOMENT) -> DependencyCheckResult:
    return DependencyCheckResult(
        satisfied=False,
        unsatisfied_nodes=["orders"],
        decision="wait",
        waiting_names=["orders"],
        waiting_until=moment + timedelta(minutes=60),
        deadline=moment + timedelta(minutes=60),
        first_unsatisfied_at=moment,
        first_in_progress_at=moment,
    )


@pytest.fixture
def org(db_session):
    org = Organization(name="HelperOrg", slug="helper-org")
    db_session.add(org)
    db_session.flush()
    return org


@pytest.fixture
def run(db_session, org):
    r = Run(
        org_id=org.id,
        target_type=NodeType.UPLOAD,
        target_id=42,
        status=RunStatus.PENDING,
    )
    db_session.add(r)
    db_session.flush()
    return r


class TestCheckDepsOrRetry:
    @patch("datanika.tasks.dependency_helpers.check_upstream_dependencies")
    def test_satisfied_returns_normally(self, mock_check, db_session, org, run):
        """When deps are satisfied, check_deps_or_retry returns without retry."""
        mock_check.return_value = DependencyCheckResult(satisfied=True)
        mock_task = MagicMock()

        check_deps_or_retry(mock_task, run.id, org.id, NodeType.UPLOAD, session=db_session)

        mock_task.retry.assert_not_called()

    @patch("datanika.tasks.dependency_helpers.check_upstream_dependencies")
    def test_a_proceed_drops_the_clocks_and_commits_the_clear(
        self, mock_check, db_session, org, run, monkeypatch
    ):
        """A finished wait must not leave its clocks or its waiting mark behind."""
        run.dep_unsatisfied_at = _MOMENT
        run.dep_in_progress_at = _MOMENT
        run.dep_waiting_for = '["orders"]'
        run.dep_waiting_until = _MOMENT + timedelta(minutes=5)
        db_session.flush()
        mock_check.return_value = DependencyCheckResult(
            satisfied=True,
            decision="proceed",
            first_unsatisfied_at=_MOMENT,
            first_in_progress_at=_MOMENT,
        )
        owned = _CommitProbe(db_session)
        monkeypatch.setattr("datanika.db.get_sync_session", lambda: owned)

        check_deps_or_retry(
            MagicMock(),
            run.id,
            org.id,
            NodeType.UPLOAD,
            dep_unsatisfied_at=_MOMENT.isoformat(),
            dep_in_progress_at=_MOMENT.isoformat(),
            now=_MOMENT + timedelta(minutes=4),
        )

        assert owned.commits == 1
        assert run.dep_unsatisfied_at is None
        assert run.dep_in_progress_at is None
        assert run.dep_waiting_for is None
        assert run.dep_waiting_until is None

    @patch("datanika.tasks.dependency_helpers.check_upstream_dependencies")
    def test_a_cleared_clock_is_not_restored_from_a_stale_message(
        self, mock_check, db_session, org, run
    ):
        """A delivery that still carries the old clock must not start the wait over."""
        mock_check.return_value = DependencyCheckResult(satisfied=True, decision="proceed")

        check_deps_or_retry(
            MagicMock(),
            run.id,
            org.id,
            NodeType.UPLOAD,
            session=db_session,
            dep_unsatisfied_at=_MOMENT.isoformat(),
            dep_in_progress_at=_MOMENT.isoformat(),
            now=_MOMENT + timedelta(minutes=30),
        )

        assert mock_check.call_args.kwargs["first_unsatisfied_at"] is None
        assert mock_check.call_args.kwargs["first_in_progress_at"] is None

    @patch("datanika.tasks.dependency_helpers.check_upstream_dependencies")
    def test_unsatisfied_triggers_retry(self, mock_check, db_session, org, run):
        """A wait wakes again in 60 seconds and carries both clocks."""
        mock_check.return_value = _waiting()
        mock_task = MagicMock()
        mock_task.retry.side_effect = Retry()

        with pytest.raises(Retry):
            check_deps_or_retry(
                mock_task, run.id, org.id, NodeType.UPLOAD, session=db_session, now=_MOMENT
            )

        mock_task.retry.assert_called_once_with(
            args=(),
            countdown=DEPENDENCY_RETRY_COUNTDOWN,
            max_retries=1,
            kwargs={
                "dep_unsatisfied_at": _MOMENT.isoformat(),
                "dep_in_progress_at": _MOMENT.isoformat(),
            },
        )
        db_session.refresh(run)
        assert run.status == RunStatus.PENDING

    @patch("datanika.tasks.dependency_helpers.check_upstream_dependencies")
    def test_a_celery_cap_does_not_end_the_wait(self, mock_check, db_session, org, run):
        """MaxRetriesExceededError schedules the same clocks again. The run stays pending."""
        mock_check.return_value = _waiting()
        mock_task = MagicMock()
        mock_task.retry.side_effect = MaxRetriesExceededError()

        with pytest.raises(Ignore):
            check_deps_or_retry(
                mock_task, run.id, org.id, NodeType.UPLOAD, session=db_session, now=_MOMENT
            )

        mock_task.apply_async.assert_called_once_with(
            kwargs={
                "dep_unsatisfied_at": _MOMENT.isoformat(),
                "dep_in_progress_at": _MOMENT.isoformat(),
            },
            countdown=DEPENDENCY_RETRY_COUNTDOWN,
        )
        db_session.refresh(run)
        assert run.status == RunStatus.PENDING
        assert run.error_message is None

    @patch("datanika.tasks.dependency_helpers.check_upstream_dependencies")
    def test_dep_attempts_does_not_end_the_wait(self, mock_check, db_session, org, run):
        """An old message's dep_attempts is accepted and does not fail the run."""
        mock_check.return_value = _waiting()
        mock_task = MagicMock()
        mock_task.retry.side_effect = Retry()

        with pytest.raises(Retry):
            check_deps_or_retry(
                mock_task,
                run.id,
                org.id,
                NodeType.UPLOAD,
                session=db_session,
                dep_attempts=5,
                now=_MOMENT,
            )

        mock_task.retry.assert_called_once()
        db_session.refresh(run)
        assert run.status == RunStatus.PENDING

    @patch("datanika.tasks.dependency_helpers.check_upstream_dependencies")
    def test_a_retry_keeps_the_slot_counter(self, mock_check, db_session, org, run):
        mock_check.return_value = _waiting()
        mock_task = MagicMock()
        mock_task.retry.side_effect = Retry()

        with pytest.raises(Retry):
            check_deps_or_retry(
                mock_task,
                run.id,
                org.id,
                NodeType.UPLOAD,
                session=db_session,
                dep_attempts=1,
                retry_kwargs={"run_id": run.id, "slot_attempts": 4, "dep_attempts": 1},
                now=_MOMENT,
            )

        mock_task.retry.assert_called_once_with(
            args=(),
            countdown=DEPENDENCY_RETRY_COUNTDOWN,
            max_retries=1,
            kwargs={
                "run_id": run.id,
                "slot_attempts": 4,
                "dep_attempts": 1,
                "dep_unsatisfied_at": _MOMENT.isoformat(),
                "dep_in_progress_at": _MOMENT.isoformat(),
            },
        )

    @patch("datanika.tasks.dependency_helpers.check_upstream_dependencies")
    def test_more_than_five_wakes_still_wait(self, mock_check, db_session, org, run):
        mock_check.return_value = _waiting()
        for _ in range(6):
            mock_task = MagicMock()
            mock_task.retry.side_effect = Retry()
            with pytest.raises(Retry):
                check_deps_or_retry(
                    mock_task, run.id, org.id, NodeType.UPLOAD, session=db_session, now=_MOMENT
                )
        db_session.refresh(run)
        assert run.status == RunStatus.PENDING
        assert mock_check.call_count == 6

    @patch("datanika.tasks.dependency_helpers.check_upstream_dependencies")
    def test_a_waiting_run_can_be_cancelled(self, mock_check, db_session, org, run):
        run.status = RunStatus.CANCELLING
        db_session.flush()
        mock_task = MagicMock()

        check_deps_or_retry(mock_task, run.id, org.id, NodeType.UPLOAD, session=db_session)

        mock_check.assert_not_called()
        mock_task.retry.assert_not_called()
        db_session.refresh(run)
        assert run.status == RunStatus.CANCELLING

    @patch("datanika.tasks.dependency_helpers.check_upstream_dependencies")
    def test_the_deadline_stores_the_english_catalog_sentence(
        self, mock_check, db_session, org, run
    ):
        deadline = _MOMENT + timedelta(minutes=60)
        mock_check.return_value = DependencyCheckResult(
            satisfied=False,
            decision="fail",
            unsatisfied_nodes=["orders"],
            fail_name="orders",
            fail_kind="still_running",
            deadline=deadline,
        )
        mock_task = MagicMock()

        with pytest.raises(MaxRetriesExceededError):
            check_deps_or_retry(
                mock_task, run.id, org.id, NodeType.UPLOAD, session=db_session, now=_MOMENT
            )

        mock_task.retry.assert_not_called()
        db_session.refresh(run)
        assert run.status == RunStatus.FAILED
        assert run.error_message == (
            f"orders was still running at {deadline}, so this run did not start."
        )

    @patch("datanika.tasks.dependency_helpers.check_upstream_dependencies")
    def test_a_redelivery_keeps_the_earlier_clock(self, mock_check, db_session, org, run):
        earlier = _MOMENT
        later = _MOMENT + timedelta(minutes=10)
        run.dep_unsatisfied_at = earlier
        db_session.flush()
        mock_check.return_value = DependencyCheckResult(satisfied=True, decision="proceed")

        check_deps_or_retry(
            MagicMock(),
            run.id,
            org.id,
            NodeType.UPLOAD,
            session=db_session,
            dep_unsatisfied_at=later.isoformat(),
            now=later,
        )

        assert mock_check.call_args.kwargs["first_unsatisfied_at"] == earlier

    @patch("datanika.tasks.dependency_helpers.check_upstream_dependencies")
    def test_nonexistent_run_returns(self, mock_check, db_session, org):
        """If run_id doesn't exist, returns without crashing."""
        mock_task = MagicMock()
        check_deps_or_retry(mock_task, 99999, org.id, NodeType.UPLOAD, session=db_session)
        mock_check.assert_not_called()
