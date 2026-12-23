"""Tests for Getting Started onboarding checklist logic.

Pure-function tests for `compute_checklist` — the helper that converts
per-org entity counts into the 5 booleans the dashboard widget renders.

`load_checklist_for_org` is the query the dashboard actually runs. core#1790
pins that query to live rows, uploads, and successful runs.
"""

from datetime import UTC, datetime

import pytest

from datanika.models.connection import Connection, ConnectionDirection, ConnectionType
from datanika.models.dependency import NodeType
from datanika.models.pipeline import Pipeline
from datanika.models.run import Run, RunStatus
from datanika.models.schedule import Schedule
from datanika.models.transformation import Transformation
from datanika.models.upload import Upload
from datanika.models.user import Organization
from datanika.services.onboarding import (
    ChecklistProgress,
    compute_checklist,
    load_checklist_for_org,
)


class TestComputeChecklistFresh:
    def test_fresh_org_has_zero_done(self):
        progress = compute_checklist(
            connection_count=0,
            pipeline_count=0,
            run_count=0,
            transformation_count=0,
            schedule_count=0,
        )
        assert progress.done_count == 0
        assert progress.total == 5
        assert progress.all_done is False
        assert progress.has_connection is False
        assert progress.has_pipeline is False
        assert progress.has_run is False
        assert progress.has_transformation is False
        assert progress.has_schedule is False


class TestComputeChecklistPartial:
    def test_single_connection_marks_first_step(self):
        progress = compute_checklist(
            connection_count=1,
            pipeline_count=0,
            run_count=0,
            transformation_count=0,
            schedule_count=0,
        )
        assert progress.has_connection is True
        assert progress.done_count == 1
        assert progress.all_done is False

    def test_many_connections_still_counts_as_one_step(self):
        # Existence, not cardinality — 42 connections is still "1 out of 5"
        progress = compute_checklist(
            connection_count=42,
            pipeline_count=0,
            run_count=0,
            transformation_count=0,
            schedule_count=0,
        )
        assert progress.has_connection is True
        assert progress.done_count == 1

    def test_three_of_five_done(self):
        progress = compute_checklist(
            connection_count=2,
            pipeline_count=1,
            run_count=5,
            transformation_count=0,
            schedule_count=0,
        )
        assert progress.done_count == 3
        assert progress.all_done is False
        assert progress.has_connection is True
        assert progress.has_pipeline is True
        assert progress.has_run is True
        assert progress.has_transformation is False
        assert progress.has_schedule is False

    def test_four_of_five_done_not_all_done(self):
        progress = compute_checklist(
            connection_count=1,
            pipeline_count=1,
            run_count=1,
            transformation_count=1,
            schedule_count=0,
        )
        assert progress.done_count == 4
        assert progress.all_done is False


class TestComputeChecklistComplete:
    def test_all_five_done(self):
        progress = compute_checklist(
            connection_count=1,
            pipeline_count=1,
            run_count=1,
            transformation_count=1,
            schedule_count=1,
        )
        assert progress.done_count == 5
        assert progress.total == 5
        assert progress.all_done is True
        assert progress.has_connection is True
        assert progress.has_pipeline is True
        assert progress.has_run is True
        assert progress.has_transformation is True
        assert progress.has_schedule is True


class TestChecklistProgressModel:
    def test_defaults(self):
        progress = ChecklistProgress()
        assert progress.has_connection is False
        assert progress.has_pipeline is False
        assert progress.has_run is False
        assert progress.has_transformation is False
        assert progress.has_schedule is False
        assert progress.done_count == 0
        assert progress.total == 5
        assert progress.all_done is False

    def test_total_is_always_five(self):
        # The 5 onboarding steps are a product decision, not a count of
        # whatever tables exist. Keep the denominator stable.
        progress = compute_checklist(
            connection_count=0,
            pipeline_count=0,
            run_count=0,
            transformation_count=0,
            schedule_count=0,
        )
        assert progress.total == 5


def _org(db_session, slug: str) -> Organization:
    org = Organization(name=slug, slug=slug)
    db_session.add(org)
    db_session.flush()
    return org


def _connection(db_session, org_id: int, name: str, direction: ConnectionDirection) -> Connection:
    row = Connection(
        org_id=org_id,
        name=name,
        connection_type=ConnectionType.CSV
        if direction == ConnectionDirection.SOURCE
        else ConnectionType.DUCKDB,
        direction=direction,
        config_encrypted="x",
    )
    db_session.add(row)
    db_session.flush()
    return row


def _upload(db_session, org_id: int, src_id: int, dst_id: int, name: str = "First Run Orders"):
    row = Upload(
        org_id=org_id,
        name=name,
        source_connection_id=src_id,
        destination_connection_id=dst_id,
    )
    db_session.add(row)
    db_session.flush()
    return row


def _pipeline(db_session, org_id: int, dst_id: int) -> Pipeline:
    row = Pipeline(org_id=org_id, name="dbt-job", destination_connection_id=dst_id)
    db_session.add(row)
    db_session.flush()
    return row


def _run(db_session, org_id: int, target_id: int, status: RunStatus) -> Run:
    row = Run(
        org_id=org_id,
        target_type=NodeType.UPLOAD,
        target_id=target_id,
        status=status,
    )
    db_session.add(row)
    db_session.flush()
    return row


def _transformation(db_session, org_id: int) -> Transformation:
    row = Transformation(org_id=org_id, name="paid_sales", sql_body="SELECT 1")
    db_session.add(row)
    db_session.flush()
    return row


def _schedule(db_session, org_id: int, target_id: int) -> Schedule:
    row = Schedule(
        org_id=org_id,
        target_type=NodeType.UPLOAD,
        target_id=target_id,
        cron_expression="0 * * * *",
    )
    db_session.add(row)
    db_session.flush()
    return row


def _soft_delete(db_session, row) -> None:
    row.deleted_at = datetime.now(UTC)
    db_session.flush()


@pytest.fixture
def org(db_session):
    return _org(db_session, "onboarding-checklist")


class TestLoadChecklistFirstRunObjects:
    def test_first_run_objects_tick_the_matching_steps(self, db_session, org):
        src = _connection(db_session, org.id, "csv-src", ConnectionDirection.SOURCE)
        dst = _connection(db_session, org.id, "duck-dst", ConnectionDirection.DESTINATION)
        upload = _upload(db_session, org.id, src.id, dst.id)
        _run(db_session, org.id, upload.id, RunStatus.SUCCESS)
        _transformation(db_session, org.id)

        progress = load_checklist_for_org(db_session, org.id)

        assert progress.has_connection is True
        assert progress.has_pipeline is True
        assert progress.has_run is True
        assert progress.has_transformation is True
        assert progress.has_schedule is False
        assert progress.done_count == 4
        assert progress.total == 5

    def test_live_pipeline_also_ticks_step_two(self, db_session, org):
        dst = _connection(db_session, org.id, "duck-dst", ConnectionDirection.DESTINATION)
        _pipeline(db_session, org.id, dst.id)

        progress = load_checklist_for_org(db_session, org.id)

        assert progress.has_pipeline is True
        assert progress.has_run is False


class TestLoadChecklistRunStatus:
    @pytest.mark.parametrize(
        "status",
        [
            RunStatus.PENDING,
            RunStatus.RUNNING,
            RunStatus.CANCELLING,
            RunStatus.FAILED,
            RunStatus.CANCELLED,
        ],
    )
    def test_non_success_run_does_not_tick_step_three(self, db_session, org, status):
        src = _connection(db_session, org.id, "csv-src", ConnectionDirection.SOURCE)
        dst = _connection(db_session, org.id, "duck-dst", ConnectionDirection.DESTINATION)
        upload = _upload(db_session, org.id, src.id, dst.id)
        _run(db_session, org.id, upload.id, status)

        progress = load_checklist_for_org(db_session, org.id)

        assert progress.has_run is False

    def test_success_run_ticks_step_three(self, db_session, org):
        src = _connection(db_session, org.id, "csv-src", ConnectionDirection.SOURCE)
        dst = _connection(db_session, org.id, "duck-dst", ConnectionDirection.DESTINATION)
        upload = _upload(db_session, org.id, src.id, dst.id)
        _run(db_session, org.id, upload.id, RunStatus.SUCCESS)

        progress = load_checklist_for_org(db_session, org.id)

        assert progress.has_run is True


class TestLoadChecklistIgnoresSoftDeletedRows:
    def test_soft_deleted_connection_does_not_tick(self, db_session, org):
        conn = _connection(db_session, org.id, "gone", ConnectionDirection.SOURCE)
        _soft_delete(db_session, conn)

        progress = load_checklist_for_org(db_session, org.id)

        assert progress.has_connection is False

    def test_soft_deleted_upload_does_not_tick_step_two(self, db_session, org):
        src = _connection(db_session, org.id, "csv-src", ConnectionDirection.SOURCE)
        dst = _connection(db_session, org.id, "duck-dst", ConnectionDirection.DESTINATION)
        upload = _upload(db_session, org.id, src.id, dst.id)
        _soft_delete(db_session, upload)

        progress = load_checklist_for_org(db_session, org.id)

        assert progress.has_pipeline is False

    def test_soft_deleted_pipeline_does_not_tick_step_two(self, db_session, org):
        dst = _connection(db_session, org.id, "duck-dst", ConnectionDirection.DESTINATION)
        pipeline = _pipeline(db_session, org.id, dst.id)
        _soft_delete(db_session, pipeline)

        progress = load_checklist_for_org(db_session, org.id)

        assert progress.has_pipeline is False

    def test_soft_deleted_success_run_does_not_tick_step_three(self, db_session, org):
        src = _connection(db_session, org.id, "csv-src", ConnectionDirection.SOURCE)
        dst = _connection(db_session, org.id, "duck-dst", ConnectionDirection.DESTINATION)
        upload = _upload(db_session, org.id, src.id, dst.id)
        run = _run(db_session, org.id, upload.id, RunStatus.SUCCESS)
        _soft_delete(db_session, run)

        progress = load_checklist_for_org(db_session, org.id)

        assert progress.has_run is False

    def test_soft_deleted_transformation_does_not_tick(self, db_session, org):
        transformation = _transformation(db_session, org.id)
        _soft_delete(db_session, transformation)

        progress = load_checklist_for_org(db_session, org.id)

        assert progress.has_transformation is False

    def test_soft_deleted_schedule_does_not_tick(self, db_session, org):
        src = _connection(db_session, org.id, "csv-src", ConnectionDirection.SOURCE)
        dst = _connection(db_session, org.id, "duck-dst", ConnectionDirection.DESTINATION)
        upload = _upload(db_session, org.id, src.id, dst.id)
        schedule = _schedule(db_session, org.id, upload.id)
        _soft_delete(db_session, schedule)

        progress = load_checklist_for_org(db_session, org.id)

        assert progress.has_schedule is False
