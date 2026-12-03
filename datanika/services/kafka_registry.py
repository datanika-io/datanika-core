"""Optional Schema Registry decode for the Kafka connector (core#1731).

A connection with no registry URL keeps :func:`datanika.services.dlt_runner._kafka_record`:
a JSON object becomes columns, and any other payload stays a raw value. When a
registry URL is set, a Confluent-framed value is decoded with the schema of its
id. JSON Schema and Avro each become columns. The registry client is injected
in tests; production fetches ``/schemas/ids/{id}`` through the egress guard.

The four SASL fields are not this module's. Registry credentials follow the
same rule those do: they live on the connection, and a copy in the pipeline
config is refused, because that column is plaintext.
"""

import json
import struct
from collections.abc import Callable

from datanika.errors import UserFacingError

KAFKA_REGISTRY_KEYS = (
    "schema_registry_url",
    "schema_registry_username",
    "schema_registry_password",
)

_PRIMITIVES = frozenset({"null", "boolean", "int", "long", "float", "double", "bytes", "string"})


def kafka_value_decoder(config: dict, dlt_config: dict, registry=None) -> Callable:
    """The row function for one Kafka connection.

    No registry URL returns ``_kafka_record`` itself. ``registry`` is the stub
    a test passes; without it the URL is fetched when a framed value arrives.
    """
    from datanika.services.dlt_runner import DltRunnerError, _kafka_record

    misplaced = sorted(key for key in KAFKA_REGISTRY_KEYS if key in dlt_config)
    if misplaced:
        raise DltRunnerError(
            "Kafka Schema Registry settings belong on the connection, not in the pipeline "
            f"config: {', '.join(misplaced)}. Set them on the Kafka connection — it stores "
            "credentials encrypted and keeps them out of error messages and backups, and the "
            "pipeline config does neither."
        )

    url = str(config.get("schema_registry_url") or "").strip()
    username = str(config.get("schema_registry_username") or "").strip()
    password = config.get("schema_registry_password") or ""
    if not url:
        if username or password:
            raise DltRunnerError(
                "schema_registry_username and schema_registry_password need "
                "schema_registry_url on the Kafka connection."
            )
        return _kafka_record

    client = registry if registry is not None else _HttpSchemaRegistry(url, username, password)

    def decode(message):
        return _decode_registered(message, client, _kafka_record)

    return decode


class _HttpSchemaRegistry:
    """Confluent Schema Registry ``GET /schemas/ids/{id}``, cached per id."""

    def __init__(self, url: str, username: str, password: str):
        self._url = url.rstrip("/")
        self._username = username
        self._password = password
        self._cache: dict[int, tuple[str, dict]] = {}

    def schema(self, schema_id: int) -> tuple[str, dict]:
        cached = self._cache.get(schema_id)
        if cached is not None:
            return cached
        loaded = self._fetch(schema_id)
        self._cache[schema_id] = loaded
        return loaded

    def _fetch(self, schema_id: int) -> tuple[str, dict]:
        import requests

        from datanika.services.dlt_runner import DltRunnerError
        from datanika.services.egress_guard import build_guarded_session, validate_egress_host

        validate_egress_host(self._url)
        auth = None
        if self._username or self._password:
            auth = (self._username, self._password)
        try:
            response = build_guarded_session().get(
                f"{self._url}/schemas/ids/{schema_id}",
                auth=auth,
                timeout=30,
            )
        except requests.RequestException as exc:
            raise DltRunnerError(
                f"Schema Registry did not answer for schema id {schema_id}: "
                f"{exc.__class__.__name__}"
            ) from exc
        if response.status_code != 200:
            raise DltRunnerError(
                f"Schema Registry returned HTTP {response.status_code} for schema id {schema_id}."
            )
        try:
            body = response.json()
            document = body["schema"]
            if isinstance(document, str):
                document = json.loads(document)
        except (ValueError, KeyError, TypeError) as exc:
            raise DltRunnerError(
                f"Schema Registry returned no schema document for id {schema_id}."
            ) from exc
        # Confluent omits schemaType on Avro subjects. JSON and Protobuf name themselves.
        kind = str(body.get("schemaType") or "AVRO").upper()
        return kind, document


def _decode_registered(message, registry, plain) -> dict:
    from datanika.services.dlt_runner import DltRunnerError

    raw = message.value
    schema_id = _framed_schema_id(raw)
    if schema_id is None:
        return plain(message)
    try:
        kind, document = registry.schema(schema_id)
        payload = bytes(raw)[5:]
        if kind == "JSON":
            columns = _json_columns(payload, document)
        elif kind == "AVRO":
            columns = _avro_columns(payload, document)
        else:
            raise DltRunnerError(
                f"Schema id {schema_id} is {kind}. The Kafka connector reads JSON Schema and Avro."
            )
    except DltRunnerError:
        raise
    except Exception as exc:
        raise DltRunnerError(
            f"Kafka message at offset {message.offset} did not decode with schema id {schema_id}: "
            f"{exc.__class__.__name__}"
        ) from exc
    return {**columns, **_provenance(message)}


def _framed_schema_id(raw) -> int | None:
    if not isinstance(raw, bytes | bytearray) or len(raw) < 5 or raw[0] != 0:
        return None
    return int.from_bytes(raw[1:5], "big")


def _provenance(message) -> dict:
    key = message.key
    if isinstance(key, bytes | bytearray):
        try:
            key = key.decode("utf-8")
        except UnicodeDecodeError:
            key = bytes(key).hex()
    return {
        "_kafka_topic": message.topic,
        "_kafka_partition": message.partition,
        "_kafka_offset": message.offset,
        "_kafka_timestamp": message.timestamp,
        "_kafka_key": key,
    }


def _json_columns(payload: bytes, schema: dict) -> dict:
    parsed = json.loads(payload.decode("utf-8"))
    if not isinstance(parsed, dict):
        return {"_kafka_value": parsed}
    properties = schema.get("properties") if isinstance(schema, dict) else None
    if not isinstance(properties, dict):
        return parsed
    columns = {}
    for name, value in parsed.items():
        columns[name] = _coerce_json(value, properties.get(name))
    return columns


def _coerce_json(value, spec):
    if not isinstance(spec, dict):
        return value
    kind = spec.get("type")
    if isinstance(kind, list):
        if value is None and "null" in kind:
            return None
        kind = next((item for item in kind if item != "null"), None)
    if kind == "integer" and isinstance(value, int) and not isinstance(value, bool):
        return value
    if kind == "number" and isinstance(value, int | float) and not isinstance(value, bool):
        return float(value)
    if kind == "string" and isinstance(value, str):
        return value
    if kind == "boolean" and isinstance(value, bool):
        return value
    return value


def _avro_columns(payload: bytes, schema) -> dict:
    value, index = _read_avro(schema, payload, 0)
    if index != len(payload):
        raise UserFacingError(f"{len(payload) - index} bytes are left after the Avro value")
    if isinstance(value, dict):
        return value
    return {"value": value}


def _read_avro(schema, buf: bytes, index: int):
    if isinstance(schema, str):
        if schema not in _PRIMITIVES:
            raise UserFacingError(f"unknown Avro type {schema}")
        return _read_primitive(schema, buf, index)
    if isinstance(schema, list):
        branch, index = _zigzag(buf, index)
        if branch < 0 or branch >= len(schema):
            raise UserFacingError(f"Avro union index {branch} is outside the schema")
        return _read_avro(schema[branch], buf, index)
    if not isinstance(schema, dict):
        raise UserFacingError("Avro schema is not a type")
    kind = schema.get("type")
    if kind == "record":
        row = {}
        for field in schema.get("fields") or []:
            row[field["name"]], index = _read_avro(field["type"], buf, index)
        return row, index
    if kind == "enum":
        symbol, index = _zigzag(buf, index)
        symbols = schema.get("symbols") or []
        if symbol < 0 or symbol >= len(symbols):
            raise UserFacingError(f"Avro enum index {symbol} is outside the schema")
        return symbols[symbol], index
    if kind == "array":
        items = []
        while True:
            count, index = _zigzag(buf, index)
            if count == 0:
                return items, index
            if count < 0:
                count = -count
                _, index = _zigzag(buf, index)
            for _ in range(count):
                item, index = _read_avro(schema["items"], buf, index)
                items.append(item)
    if kind == "map":
        mapping = {}
        while True:
            count, index = _zigzag(buf, index)
            if count == 0:
                return mapping, index
            if count < 0:
                count = -count
                _, index = _zigzag(buf, index)
            for _ in range(count):
                key, index = _read_primitive("string", buf, index)
                mapping[key], index = _read_avro(schema["values"], buf, index)
    if kind == "fixed":
        size = int(schema["size"])
        return _take(buf, index, size), index + size
    if isinstance(kind, str | list | dict):
        return _read_avro(kind, buf, index)
    raise UserFacingError("Avro schema has no type")


def _read_primitive(kind: str, buf: bytes, index: int):
    if kind == "null":
        return None, index
    if kind == "boolean":
        raw = _take(buf, index, 1)
        return bool(raw[0]), index + 1
    if kind in {"int", "long"}:
        return _zigzag(buf, index)
    if kind == "float":
        raw = _take(buf, index, 4)
        return struct.unpack("<f", raw)[0], index + 4
    if kind == "double":
        raw = _take(buf, index, 8)
        return struct.unpack("<d", raw)[0], index + 8
    if kind == "bytes":
        length, index = _zigzag(buf, index)
        if length < 0:
            raise UserFacingError("negative Avro bytes length")
        return _take(buf, index, length), index + length
    if kind == "string":
        length, index = _zigzag(buf, index)
        if length < 0:
            raise UserFacingError("negative Avro string length")
        return _take(buf, index, length).decode("utf-8"), index + length
    raise UserFacingError(f"unknown Avro type {kind}")


def _zigzag(buf: bytes, index: int) -> tuple[int, int]:
    result = 0
    shift = 0
    for _ in range(10):
        byte = _take(buf, index, 1)[0]
        index += 1
        result |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return (result >> 1) ^ -(result & 1), index
        shift += 7
    raise UserFacingError("Avro varint is longer than 10 bytes")


def _take(buf: bytes, index: int, size: int) -> bytes:
    end = index + size
    if size < 0 or end > len(buf):
        raise UserFacingError("truncated Avro value")
    return buf[index:end]
