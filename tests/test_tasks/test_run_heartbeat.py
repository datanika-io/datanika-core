"""One bad heartbeat tick must not kill the thread (core#1764)."""

from __future__ import annotations

import time

from datanika.tasks.run_heartbeat import heartbeat_while_working


class _Session:
    def __init__(self, n: int, state: dict) -> None:
        self.n = n
        self.state = state

    def commit(self) -> None:
        return None

    def rollback(self) -> None:
        return None

    def close(self) -> None:
        self.state["closes"] += 1
        if self.n == 2:
            raise RuntimeError("close failed")


def test_a_failed_tick_does_not_stop_the_next_one(monkeypatch):
    """Opening the session and closing it both sit inside the loop.

    Either one raising used to leave the thread, so a live engine looked dead
    after five minutes.
    """
    state = {"n": 0, "touches": 0, "closes": 0}

    def get_sync_session():
        state["n"] += 1
        if state["n"] == 1:
            raise RuntimeError("session open failed")
        return _Session(state["n"], state)

    def touch(self, session, org_id, run_id):
        state["touches"] += 1

    monkeypatch.setattr("datanika.db.get_sync_session", get_sync_session)
    monkeypatch.setattr(
        "datanika.services.execution_service.ExecutionService.touch_heartbeat", touch
    )

    with heartbeat_while_working(1, 2, interval_s=0.01):
        deadline = time.monotonic() + 2
        while state["touches"] < 2 and time.monotonic() < deadline:
            time.sleep(0.01)

    assert state["n"] >= 3
    assert state["touches"] >= 2
    assert state["closes"] >= 1
