"""Kafka Schema Registry on the existing connector (core#1731).

A stub registry is the proof. No broker, no registry host, no Docker.
"""

import pytest

from datanika.services.connection_schemas import CONFIG_SCHEMAS
from datanika.services.dlt_runner import DltRunnerError, _kafka_record
from datanika.services.kafka_registry import kafka_value_decoder

#: The fields the published Kafka page tells a reader to count.
#: Three — bootstrap servers, topics, consumer group — means the deployment
#: predates broker auth. Seven means the four SASL fields are on the form too.
#: Registry fields are optional and are not part of that count: a connection
#: with no registry still has exactly these seven.
_PUBLISHED_FIELDS = (
    "bootstrap_servers",
    "topics",
    "group_id",
    "security_protocol",
    "sasl_mechanism",
    "sasl_plain_username",
    "sasl_plain_password",
)

_JSON_SCHEMA = {
    "type": "object",
    "properties": {
        "order_id": {"type": "integer"},
        "sku": {"type": "string"},
    },
}

_AVRO_SCHEMA = {
    "type": "record",
    "name": "Order",
    "fields": [
        {"name": "order_id", "type": "long"},
        {"name": "sku", "type": "string"},
    ],
}

# order_id=7 (zigzag long 0x0E), sku="abc" (length zigzag 0x06, then the bytes).
_AVRO_PAYLOAD = bytes([0x0E, 0x06, 0x61, 0x62, 0x63])


class _Message:
    def __init__(self, value, *, topic="orders", partition=0, offset=1, timestamp=0, key=b"k"):
        self.value = value
        self.topic = topic
        self.partition = partition
        self.offset = offset
        self.timestamp = timestamp
        self.key = key


class _StubRegistry:
    def __init__(self, schemas: dict[int, tuple[str, dict]]):
        self.schemas = schemas

    def schema(self, schema_id: int) -> tuple[str, dict]:
        return self.schemas[schema_id]


def _frame(schema_id: int, payload: bytes) -> bytes:
    return b"\x00" + schema_id.to_bytes(4, "big") + payload


def _registry_decoder():
    return kafka_value_decoder(
        {"schema_registry_url": "https://registry.example"},
        {},
        registry=_StubRegistry(
            {
                1: ("JSON", _JSON_SCHEMA),
                2: ("AVRO", _AVRO_SCHEMA),
            }
        ),
    )


class TestKafkaSchemaRegistry:
    def test_a_connection_with_no_registry_keeps_the_published_field_count(self):
        props = CONFIG_SCHEMAS["kafka"]["properties"]
        registry = [key for key in props if key.startswith("schema_registry_")]
        base = [key for key in props if key not in registry]
        assert registry, "optional registry settings are missing from the kafka schema"
        assert base == list(_PUBLISHED_FIELDS)
        assert len(base) == 7
        assert set(registry).isdisjoint(CONFIG_SCHEMAS["kafka"]["required"])

    def test_no_registry_still_lands_a_plain_json_object(self):
        message = _Message(b'{"order_id": 7, "sku": "abc"}')
        decode = kafka_value_decoder({"bootstrap_servers": "broker:9092"}, {})
        row = decode(message)
        assert row == _kafka_record(message)
        assert row["order_id"] == 7
        assert row["sku"] == "abc"
        assert "_kafka_value" not in row

    def test_a_registered_json_message_and_an_avro_message_land_as_columns(self):
        decode = _registry_decoder()
        json_row = decode(
            _Message(_frame(1, b'{"order_id": 7, "sku": "abc"}'), offset=11, key=b"json")
        )
        avro_row = decode(_Message(_frame(2, _AVRO_PAYLOAD), offset=12, key=b"avro"))

        assert json_row["order_id"] == 7
        assert json_row["sku"] == "abc"
        assert isinstance(json_row["order_id"], int)
        assert json_row["_kafka_topic"] == "orders"
        assert json_row["_kafka_offset"] == 11
        assert json_row["_kafka_key"] == "json"
        assert "_kafka_value" not in json_row
        assert "_kafka_value_raw" not in json_row

        assert avro_row["order_id"] == 7
        assert avro_row["sku"] == "abc"
        assert isinstance(avro_row["order_id"], int)
        assert avro_row["_kafka_topic"] == "orders"
        assert avro_row["_kafka_offset"] == 12
        assert avro_row["_kafka_key"] == "avro"
        assert "_kafka_value" not in avro_row
        assert "_kafka_value_raw" not in avro_row

    def test_a_registry_secret_in_pipeline_config_is_refused(self):
        with pytest.raises(DltRunnerError, match="schema_registry_password"):
            kafka_value_decoder(
                {"bootstrap_servers": "broker:9092"},
                {"schema_registry_password": "secret-value"},
            )
