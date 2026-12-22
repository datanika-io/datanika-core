"""The Redis probe's clock starts when the worker is ready (core#1764)."""

from pathlib import Path

PROBE = Path(__file__).resolve().parents[2] / "scripts" / "redis_redelivery_probe.py"


def test_the_observation_window_starts_when_the_worker_is_ready():
    text = PROBE.read_text(encoding="utf-8")
    assert "deadline = started + SECOND_WINDOW_S" not in text
    assert "deadline = observation_deadline(ready_mono)" in text
