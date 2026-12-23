"""Onboarding service — Getting Started checklist progress for a single org.

The checklist has 5 fixed steps. Progress is derived from existing tables
(connections, uploads, pipelines, runs, transformations, schedules) filtered
by org_id and ``deleted_at IS NULL`` — no new columns are stored for the
progress itself. Dismissal is tracked separately on the user model.

Step 2 ticks when the organisation has a live upload or a live pipeline.
Step 3 ticks only when a live run has status ``success``. A checklist tick
is not a successful first run, and a successful run is not destination-row
proof.
"""

from pydantic import BaseModel
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from datanika.models.connection import Connection
from datanika.models.pipeline import Pipeline
from datanika.models.run import Run, RunStatus
from datanika.models.schedule import Schedule
from datanika.models.transformation import Transformation
from datanika.models.upload import Upload

CHECKLIST_TOTAL = 5


class ChecklistProgress(BaseModel):
    has_connection: bool = False
    has_pipeline: bool = False
    has_run: bool = False
    has_transformation: bool = False
    has_schedule: bool = False

    @property
    def done_count(self) -> int:
        return sum(
            (
                self.has_connection,
                self.has_pipeline,
                self.has_run,
                self.has_transformation,
                self.has_schedule,
            )
        )

    @property
    def total(self) -> int:
        return CHECKLIST_TOTAL

    @property
    def all_done(self) -> bool:
        return self.done_count == CHECKLIST_TOTAL


def compute_checklist(
    *,
    connection_count: int,
    pipeline_count: int,
    run_count: int,
    transformation_count: int,
    schedule_count: int,
) -> ChecklistProgress:
    return ChecklistProgress(
        has_connection=connection_count > 0,
        has_pipeline=pipeline_count > 0,
        has_run=run_count > 0,
        has_transformation=transformation_count > 0,
        has_schedule=schedule_count > 0,
    )


def load_checklist_for_org(session: Session, org_id: int) -> ChecklistProgress:
    def _count(model, *extra) -> int:
        stmt = (
            select(func.count())
            .select_from(model)
            .where(model.org_id == org_id, model.deleted_at.is_(None), *extra)
        )
        return int(session.execute(stmt).scalar_one())

    return compute_checklist(
        connection_count=_count(Connection),
        pipeline_count=_count(Upload) + _count(Pipeline),
        run_count=_count(Run, Run.status == RunStatus.SUCCESS),
        transformation_count=_count(Transformation),
        schedule_count=_count(Schedule),
    )
