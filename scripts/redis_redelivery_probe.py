"""Record whether Redis redelivers an in-flight Celery task (core#1764).

Does not import datanika. Versions are the ones locked in this repo
(celery 5.6.2, kombu 5.6.2, redis 6.4.0). Production leaves kombu's
visibility timeout at its default of 3600s and sets ``task_acks_late``.
This probe sets ``visibility_timeout`` to 1s so a restore cycle can show
a redelivery. It does not change the production setting.

kombu schedules ``maybe_restore_messages`` with ``call_repeatedly(10)``.
The first call restores; the next nine return immediately
(``(_vrestore_count - 1) % 10``). ``on_poll_init`` would consume that first
call, but the worker registers the loop before it opens a channel, so the
first restoring call lands about 10s after the consumer starts and the next
one about 100s later. The long task stays unacked across both. A count of 1
after both is "did not reproduce". A count of 2 or more is "reproduced".

Exit 1 when the reading cannot be trusted: Redis never answers, the worker
never becomes ready, the worker exits early, the short task does not run
exactly once, or the long task never starts.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

EXPECTED_CELERY = "5.6.2"
EXPECTED_KOMBU = "5.6.2"
EXPECTED_REDIS = "6.4.0"
VISIBILITY_TIMEOUT_S = 1
LONG_SLEEP_S = 160
READY_TIMEOUT_S = 45
# Past the ~10s restore. Stop here only when a second start was already seen.
FIRST_WINDOW_S = 45
# Past the ~110s restore, before the one after that (~200s) can add a third start.
SECOND_WINDOW_S = 130
SAMPLE_EVERY_S = 5

BROKER = os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/0")

from celery import Celery  # type: ignore[import-untyped]  # noqa: E402
from celery import __version__ as celery_version  # noqa: E402
from kombu import __version__ as kombu_version  # type: ignore[import-untyped]  # noqa: E402
from redis import Redis  # noqa: E402
from redis import __version__ as redis_version  # noqa: E402

app = Celery("redelivery_probe", broker=BROKER)
app.conf.update(
    task_acks_late=True,
    worker_prefetch_multiplier=1,
    task_ignore_result=True,
    broker_connection_retry_on_startup=True,
    broker_transport_options={"visibility_timeout": VISIBILITY_TIMEOUT_S},
)


def _client() -> Redis:
    return Redis.from_url(BROKER)


def _as_int(value: object) -> int:
    """Redis answers int, bytes or str. Reject anything else, including a coroutine."""
    if isinstance(value, bool) or not isinstance(value, int | bytes | str):
        raise TypeError(f"redis counter was {type(value).__name__}")
    return int(value)


@app.task(name="probe.control")
def control() -> None:
    _client().incr("probe:control")


@app.task(name="probe.long")
def long_task() -> None:
    """Count every delivery. Only the claim winner does the long sleep.

    The broker can still deliver the message twice. ``probe:engine`` counts
    the one start that would call the engine. The second delivery returns.
    """
    client = _client()
    _as_int(client.incr("probe:long"))
    if client.set("probe:claim", b"1", nx=True) is True:
        client.incr("probe:engine")
        time.sleep(LONG_SLEEP_S)


def _versions_ok() -> bool:
    print(
        f"PROBE versions celery={celery_version} kombu={kombu_version} redis={redis_version}",
        flush=True,
    )
    return (
        celery_version == EXPECTED_CELERY
        and kombu_version == EXPECTED_KOMBU
        and redis_version == EXPECTED_REDIS
    )


def _wait_for_redis(client: Redis) -> bool:
    deadline = time.monotonic() + 30
    last = "never tried"
    while time.monotonic() < deadline:
        try:
            client.ping()
            return True
        except Exception as exc:  # noqa: BLE001 — the harness reports the last error and exits
            last = f"{type(exc).__name__}: {exc}"
            time.sleep(1)
    print(f"PROBE redis unreachable: {last}", flush=True)
    return False


def _queue_len(client: Redis) -> int:
    total = 0
    for key in client.scan_iter(match="celery*"):
        if client.type(key) == b"list":
            total += _as_int(client.llen(key))
    return total


def _sample(client: Redis, started: float) -> dict[str, int | float]:
    return {
        "t": round(time.monotonic() - started, 1),
        "control": _as_int(client.get("probe:control") or 0),
        "long": _as_int(client.get("probe:long") or 0),
        "engine": _as_int(client.get("probe:engine") or 0),
        "unacked": _as_int(client.zcard("unacked_index")),
        "queued": _queue_len(client),
    }


def _tail(path: Path, lines: int = 40) -> str:
    text = path.read_text(encoding="utf-8", errors="replace").splitlines()
    return "\n".join(text[-lines:])


def _worker(log_path: Path) -> subprocess.Popen[str]:
    script_dir = str(Path(__file__).resolve().parent)
    env = os.environ.copy()
    env["PYTHONPATH"] = script_dir + os.pathsep + env.get("PYTHONPATH", "")
    env["PYTHONUNBUFFERED"] = "1"
    env["REDIS_URL"] = BROKER
    # Fixed arguments, no shell. sys.executable is this job's interpreter.
    return subprocess.Popen(  # noqa: S603
        [
            sys.executable,
            "-m",
            "celery",
            "-A",
            "redis_redelivery_probe:app",
            "worker",
            "--concurrency=2",
            "--pool=prefork",
            "--loglevel=info",
            "--without-gossip",
            "--without-mingle",
            "--without-heartbeat",
        ],
        cwd=script_dir,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )


def _drain(proc: subprocess.Popen[str], log_path: Path, ready: threading.Event) -> None:
    assert proc.stdout is not None
    with log_path.open("a", encoding="utf-8") as handle:
        for line in proc.stdout:
            handle.write(line)
            handle.flush()
            if " ready." in line:
                ready.set()


def _stop(proc: subprocess.Popen[str]) -> None:
    if proc.poll() is not None:
        return
    proc.terminate()
    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=10)


def observation_deadline(ready_mono: float) -> float:
    """Second restore is ~110s after the consumer is up, not after this process started."""
    return ready_mono + SECOND_WINDOW_S


def main() -> int:
    if not _versions_ok():
        print(
            "PROBE harness broken: pinned celery/kombu/redis "
            f"{EXPECTED_CELERY}/{EXPECTED_KOMBU}/{EXPECTED_REDIS}",
            flush=True,
        )
        return 1
    client = _client()
    if not _wait_for_redis(client):
        return 1
    client.flushdb()

    with tempfile.NamedTemporaryFile(
        prefix="redis-redelivery-", suffix=".log", delete=False
    ) as raw:
        log_path = Path(raw.name)
    proc = _worker(log_path)
    ready = threading.Event()
    threading.Thread(target=_drain, args=(proc, log_path, ready), daemon=True).start()
    started = time.monotonic()
    samples: list[dict[str, int | float]] = []
    try:
        if not ready.wait(READY_TIMEOUT_S):
            print("PROBE harness broken: worker did not become ready", flush=True)
            print(_tail(log_path), flush=True)
            return 1
        ready_mono = time.monotonic()
        ready_at = round(ready_mono - started, 1)
        print(f"PROBE worker_ready_s={ready_at}", flush=True)
        control.delay()
        long_task.delay()
        deadline = observation_deadline(ready_mono)
        next_sample = time.monotonic()
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                print(f"PROBE harness broken: worker exited {proc.returncode}", flush=True)
                print(_tail(log_path), flush=True)
                return 1
            now = time.monotonic()
            if now >= next_sample:
                snap = _sample(client, started)
                samples.append(snap)
                print("PROBE sample " + json.dumps(snap), flush=True)
                next_sample = now + SAMPLE_EVERY_S
                if int(snap["long"]) >= 2 and int(snap["control"]) == 1:
                    break
            time.sleep(0.5)
        final = _sample(client, started)
    finally:
        _stop(proc)

    control_n = int(final["control"])
    long_n = int(final["long"])
    engine_n = int(final["engine"])
    received = log_path.read_text(encoding="utf-8", errors="replace").count("Received task")
    print(f"PROBE control_executions={control_n}", flush=True)
    print(f"PROBE long_executions={long_n}", flush=True)
    print(f"PROBE engine_executions={engine_n}", flush=True)
    print(f"PROBE received_task_lines={received}", flush=True)
    print("PROBE samples " + json.dumps(samples), flush=True)
    if control_n != 1 or long_n < 1 or engine_n != 1:
        print(
            "PROBE harness broken: control must be 1, the long task must start, "
            "and exactly one delivery wins the claim",
            flush=True,
        )
        print(_tail(log_path), flush=True)
        return 1
    reproduced = "yes" if long_n >= 2 else "no"
    print(f"PROBE reproduced={reproduced}", flush=True)
    if reproduced == "no":
        print(
            "PROBE note: long stayed 1 across the ~10s restore and the ~110s restore. "
            f"Last sample unacked={final['unacked']} queued={final['queued']}.",
            flush=True,
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
