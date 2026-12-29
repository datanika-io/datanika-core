"""Read whether Redis still holds a Celery message for a run.

The broker is Redis. A ready message sits on a ``celery`` list, including the
priority variants kombu names with ``\\x06\\x16``. A message a worker has taken
and not yet acknowledged sits in the ``unacked`` hash. Retry and countdown
deliveries use the same two places: Redis has no separate delayed queue, and
the worker holds an ETA message unacked until it runs.

A read that cannot finish is not an empty broker.

Queue lists and the unacked hash are not one snapshot. A restore moves a
message from unacked onto a queue; a delivery moves it the other way. Reading
queues and then unacked can miss a restore. Reading unacked and then queues
can miss a delivery. The reader therefore takes unacked, then the queues, then
unacked again, and unions the run ids.
"""

from __future__ import annotations

import base64
import binascii
import json
from typing import Any

from kombu.utils.json import loads

RUN_TASKS = frozenset(
    {
        "datanika.run_upload",
        "datanika.run_pipeline",
        "datanika.run_transformation",
    }
)
_PRIORITY_SEP = "\x06\x16"
_QUEUE = "celery"
_UNACKED = "unacked"


class BrokerUnreadableError(RuntimeError):
    """The broker could not be read completely, so absence is not a fact."""


def _as_str(value: object) -> str:
    if isinstance(value, bytes):
        return value.decode("utf-8")
    if isinstance(value, str):
        return value
    raise BrokerUnreadableError(f"broker value was {type(value).__name__}")


def _as_key(value: object) -> str:
    return _as_str(value)


def _is_queue_key(key: str) -> bool:
    return key == _QUEUE or key.startswith(_QUEUE + _PRIORITY_SEP)


def _run_id_from_envelope(envelope: object) -> int | None:
    if not isinstance(envelope, dict):
        raise BrokerUnreadableError("broker payload was not a Celery envelope")
    headers = envelope.get("headers") or {}
    if not isinstance(headers, dict):
        raise BrokerUnreadableError("broker payload headers were not a mapping")
    task = headers.get("task")
    body = envelope.get("body")
    properties = envelope.get("properties") or {}
    if not isinstance(properties, dict):
        raise BrokerUnreadableError("broker payload properties were not a mapping")
    body_encoding = properties.get("body_encoding")
    if body_encoding == "base64":
        if isinstance(body, str):
            body = body.encode("ascii")
        if not isinstance(body, bytes):
            raise BrokerUnreadableError("broker payload body was not base64")
        try:
            body = base64.b64decode(body, validate=True)
        except (binascii.Error, ValueError) as exc:
            raise BrokerUnreadableError("broker payload body was not base64") from exc
    if isinstance(body, bytes):
        body = body.decode("utf-8")
    if isinstance(body, str):
        try:
            body = json.loads(body)
        except json.JSONDecodeError as exc:
            raise BrokerUnreadableError("broker payload body was not JSON") from exc
    if not isinstance(body, list | tuple) or len(body) < 2:
        raise BrokerUnreadableError("broker payload body was not a Celery call")
    kwargs = body[1]
    if not isinstance(kwargs, dict):
        raise BrokerUnreadableError("broker payload kwargs were not a mapping")
    if task not in RUN_TASKS:
        return None
    run_id = kwargs.get("run_id")
    if not isinstance(run_id, int):
        raise BrokerUnreadableError("run task payload had no integer run_id")
    return run_id


def _run_id_from_queue_item(raw: object) -> int | None:
    try:
        envelope = loads(_as_str(raw))
    except BrokerUnreadableError:
        raise
    except Exception as exc:
        raise BrokerUnreadableError("queued broker payload could not be decoded") from exc
    return _run_id_from_envelope(envelope)


def _run_id_from_unacked_item(raw: object) -> int | None:
    try:
        packed = loads(_as_str(raw))
    except BrokerUnreadableError:
        raise
    except Exception as exc:
        raise BrokerUnreadableError("unacked broker payload could not be decoded") from exc
    if not isinstance(packed, list | tuple) or not packed:
        raise BrokerUnreadableError("unacked broker payload was not a kombu record")
    message = packed[0]
    if isinstance(message, dict):
        return _run_id_from_envelope(message)
    return _run_id_from_queue_item(message)


def _default_client() -> Any:
    from redis import Redis

    from datanika.config import settings

    return Redis.from_url(settings.redis_url)


def _collect_queue_run_ids(redis_client: Any, held: set[int]) -> None:
    for raw_key in redis_client.scan_iter(match=f"{_QUEUE}*"):
        key = _as_key(raw_key)
        if not _is_queue_key(key):
            continue
        kind = redis_client.type(raw_key)
        kind_name = kind.decode("utf-8") if isinstance(kind, bytes) else str(kind)
        if kind_name != "list":
            continue
        for item in redis_client.lrange(raw_key, 0, -1):
            run_id = _run_id_from_queue_item(item)
            if run_id is not None:
                held.add(run_id)


def _collect_unacked_run_ids(redis_client: Any, held: set[int]) -> None:
    for item in redis_client.hvals(_UNACKED):
        run_id = _run_id_from_unacked_item(item)
        if run_id is not None:
            held.add(run_id)


def run_ids_held_by_broker(client: Any | None = None) -> set[int]:
    """Return every run id whose message the broker still holds.

    Raises :class:`BrokerUnreadableError` when Redis does not answer or a payload
    on a queue or unacked list cannot be decoded. Callers must not treat that
    as "no message".
    """
    redis_client = _default_client() if client is None else client
    held: set[int] = set()
    try:
        redis_client.ping()
        # Unacked, queues, unacked: a restore after the first unacked read is
        # on a queue; a delivery after the queue read is in the second unacked.
        _collect_unacked_run_ids(redis_client, held)
        _collect_queue_run_ids(redis_client, held)
        _collect_unacked_run_ids(redis_client, held)
    except BrokerUnreadableError:
        raise
    except Exception as exc:
        raise BrokerUnreadableError("broker read failed") from exc
    return held
