"""The Redis broker reader sees queued, unacked, and retry messages for a run."""

from __future__ import annotations

import base64
import json

from kombu.utils.json import dumps, loads


def _call_body(run_id: int) -> str:
    return json.dumps(
        [[], {"run_id": run_id, "org_id": 3, "scheduled": False}, {"callbacks": None}],
        separators=(",", ":"),
    )


def _envelope(run_id: int, task: str = "datanika.run_upload") -> str:
    return dumps(
        {
            "body": _call_body(run_id),
            "content-encoding": "utf-8",
            "content-type": "application/json",
            "headers": {"task": task, "id": f"id-{run_id}"},
            "properties": {"correlation_id": f"id-{run_id}"},
        }
    )


def _redis_envelope(run_id: int, task: str = "datanika.run_upload") -> str:
    """Protocol-2 envelope as kombu Redis stores it: body is base64."""
    encoded = base64.b64encode(_call_body(run_id).encode("utf-8")).decode("ascii")
    return dumps(
        {
            "body": encoded,
            "content-encoding": "utf-8",
            "content-type": "application/json",
            "headers": {"task": task, "id": f"id-{run_id}"},
            "properties": {
                "correlation_id": f"id-{run_id}",
                "body_encoding": "base64",
            },
        }
    )


class _Redis:
    def __init__(self):
        self.lists: dict[str, list[str]] = {}
        self.hashes: dict[str, dict[str, str]] = {}
        self.fail = False

    def ping(self):
        if self.fail:
            raise ConnectionError("redis down")
        return True

    def scan_iter(self, match: str = "*"):
        if self.fail:
            raise ConnectionError("redis down")
        prefix = match.rstrip("*")
        for key in list(self.lists) + list(self.hashes):
            if key.startswith(prefix) or match == "*":
                yield key

    def type(self, key):
        if key in self.lists:
            return b"list"
        if key in self.hashes:
            return b"hash"
        return b"none"

    def lrange(self, key, start, end):
        items = self.lists.get(key, [])
        if end == -1:
            return items[start:]
        return items[start : end + 1]

    def hvals(self, key):
        return list(self.hashes.get(key, {}).values())


class _RestoreBetweenReads(_Redis):
    """Move one unacked message onto the queue after queues are read, before unacked."""

    def __init__(self, run_id: int):
        super().__init__()
        self._tag = "tag"
        self._payload = dumps([_envelope(run_id), "", "celery"])
        self.hashes["unacked"] = {self._tag: self._payload}
        self._queue_keys_seen: list[str] = []
        self._queues_observed = False
        self._restored = False

    def scan_iter(self, match: str = "*"):
        keys = list(super().scan_iter(match=match))
        self._queue_keys_seen = [key for key in keys if str(key).startswith("celery")]
        yield from keys
        if not self._queue_keys_seen:
            self._queues_observed = True
            self._restore_if_gap()

    def lrange(self, key, start, end):
        items = super().lrange(key, start, end)
        if key in self._queue_keys_seen and key == self._queue_keys_seen[-1]:
            self._queues_observed = True
            self._restore_if_gap()
        return items

    def hvals(self, key):
        self._restore_if_gap()
        return super().hvals(key)

    def _restore_if_gap(self):
        if self._restored or not self._queues_observed:
            return
        packed = self.hashes.get("unacked", {}).pop(self._tag, None)
        if packed is None:
            return
        self.lists.setdefault("celery", []).append(_envelope_from_unacked(packed))
        self._restored = True


class _DeliverBetweenReads(_Redis):
    """Move one queued message into unacked after unacked is read, before queues."""

    def __init__(self, run_id: int):
        super().__init__()
        self._payload = _envelope(run_id)
        self.lists["celery"] = [self._payload]
        self._unacked_observed = False
        self._delivered = False

    def hvals(self, key):
        items = super().hvals(key)
        self._unacked_observed = True
        self._deliver_if_gap()
        return items

    def scan_iter(self, match: str = "*"):
        self._deliver_if_gap()
        yield from super().scan_iter(match=match)

    def lrange(self, key, start, end):
        self._deliver_if_gap()
        return super().lrange(key, start, end)

    def _deliver_if_gap(self):
        if self._delivered or not self._unacked_observed:
            return
        queued = self.lists.get("celery", [])
        if self._payload not in queued:
            return
        queued.remove(self._payload)
        self.hashes.setdefault("unacked", {})["tag"] = dumps([self._payload, "", "celery"])
        self._delivered = True


def _envelope_from_unacked(packed: str) -> str:
    loaded = loads(packed)
    return loaded[0]


def test_a_queued_run_message_is_held():
    from datanika.services.broker_holds_run import run_ids_held_by_broker

    client = _Redis()
    client.lists["celery"] = [_envelope(11)]
    assert 11 in run_ids_held_by_broker(client)


def test_a_redis_base64_queued_run_message_is_held():
    """kombu Redis encodes the JSON body as base64. The reader must still see the run."""
    from datanika.services.broker_holds_run import run_ids_held_by_broker

    client = _Redis()
    client.lists["celery"] = [_redis_envelope(21)]
    assert 21 in run_ids_held_by_broker(client)


def test_a_redis_base64_unacked_run_message_is_held():
    from datanika.services.broker_holds_run import run_ids_held_by_broker

    client = _Redis()
    client.hashes["unacked"] = {"tag": dumps([_redis_envelope(22), "", "celery"])}
    assert 22 in run_ids_held_by_broker(client)


def test_an_unacked_run_message_is_held():
    from datanika.services.broker_holds_run import run_ids_held_by_broker

    client = _Redis()
    client.hashes["unacked"] = {"tag": dumps([_envelope(12), "", "celery"])}
    assert 12 in run_ids_held_by_broker(client)


def test_a_priority_queue_run_message_is_held():
    from datanika.services.broker_holds_run import run_ids_held_by_broker

    client = _Redis()
    client.lists["celery\x06\x163"] = [_envelope(13)]
    assert 13 in run_ids_held_by_broker(client)


def test_an_unrelated_task_is_not_a_run_message():
    from datanika.services.broker_holds_run import run_ids_held_by_broker

    client = _Redis()
    client.lists["celery"] = [_envelope(14, task="datanika.run_maintenance")]
    assert 14 not in run_ids_held_by_broker(client)


def test_an_unreadable_broker_raises():
    from datanika.services.broker_holds_run import BrokerUnreadableError, run_ids_held_by_broker

    client = _Redis()
    client.fail = True
    try:
        run_ids_held_by_broker(client)
    except BrokerUnreadableError:
        return
    raise AssertionError("an unreadable broker must not look empty")


def test_a_message_restored_from_unacked_during_the_read_is_held():
    """Queues-then-unacked can miss a restore that happens between those two reads."""
    from datanika.services.broker_holds_run import run_ids_held_by_broker

    client = _RestoreBetweenReads(31)
    assert 31 in run_ids_held_by_broker(client)
    assert client._restored


def test_a_message_delivered_from_the_queue_during_the_read_is_held():
    """Unacked-then-queues can miss a delivery that happens between those two reads."""
    from datanika.services.broker_holds_run import run_ids_held_by_broker

    client = _DeliverBetweenReads(32)
    assert 32 in run_ids_held_by_broker(client)
    assert client._delivered


def test_a_payload_that_cannot_be_parsed_raises():
    from datanika.services.broker_holds_run import BrokerUnreadableError, run_ids_held_by_broker

    client = _Redis()
    client.lists["celery"] = ["not-a-celery-message"]
    try:
        run_ids_held_by_broker(client)
    except BrokerUnreadableError:
        return
    raise AssertionError("an unreadable payload must not look like a missing run")
