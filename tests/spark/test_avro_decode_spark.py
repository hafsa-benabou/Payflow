"""Confluent-framed Avro decoding (avro_decode.decode_kafka_values), in Spark.

Covers the 3 poison flavours of generator/producer.py, Avro schema resolution
(v1 writer -> v2 reader) and the PERMISSIVE trap: for a truncated body, from_avro
returns a struct whose fields are all null, NOT a null struct.
"""

import json
import struct

import pytest

from payflow.common.avro_decode import decode_kafka_values

WRITER_V1 = json.dumps({"type": "record", "name": "T", "namespace": "payflow.test", "fields": [
    {"name": "transaction_id", "type": "string"},
    {"name": "amount", "type": "string"},
]})
READER_V2 = json.dumps({"type": "record", "name": "T", "namespace": "payflow.test", "fields": [
    {"name": "transaction_id", "type": "string"},
    {"name": "amount", "type": "string"},
    {"name": "device_id", "type": ["null", "string"], "default": None},
]})
UNKNOWN_ID = 2**31 - 1  # same id as the generator's poison flavour 2


class StubRegistry:
    """Writer schemas by id, like SchemaRegistry.schema_by_id (no HTTP)."""

    def __init__(self, schemas):
        self.schemas = schemas

    def schema_by_id(self, schema_id):
        return self.schemas.get(schema_id)


def avro_string(text: str) -> bytes:
    """Avro binary string: zig-zag varint length, then UTF-8 bytes."""
    raw = text.encode("utf-8")
    length = len(raw) << 1  # zig-zag of a non-negative int
    out = bytearray()
    while length > 0x7F:
        out.append((length & 0x7F) | 0x80)
        length >>= 7
    out.append(length)
    return bytes(out) + raw


def frame(schema_id: int, body: bytes) -> bytes:
    return b"\x00" + struct.pack(">I", schema_id) + body


MESSAGES = {
    "valid_v1": frame(1, avro_string("t-1") + avro_string("12.50")),
    # union ["null", "string"]: branch index 1 (zig-zag 2), then the string
    "valid_v2": frame(2, avro_string("t-2") + avro_string("7.00") + b"\x02" + avro_string("dev-9")),
    "truncated_body": frame(1, b"\x48ab"),                             # poison flavour 1
    "plain_json": b'{"transaction_id": "not-avro", "amount": 12.5}',  # poison flavour 0
    "unknown_schema_id": frame(UNKNOWN_ID, b"\x00\x00\x00\x00"),      # poison flavour 2
    "too_short": b"\x00\x00",
}


@pytest.fixture(scope="module")
def decoded(spark):
    frame_df = spark.createDataFrame(
        [(name, bytearray(value)) for name, value in MESSAGES.items()], "name string, value binary")
    result, info = decode_kafka_values(frame_df, StubRegistry({1: WRITER_V1, 2: READER_V2}), READER_V2)
    rows = {r["name"]: r for r in result.select("name", "schema_id", "decode_error", "data").collect()}
    return rows, info


def test_v1_message_is_resolved_onto_the_v2_reader(decoded):
    rows, _ = decoded
    row = rows["valid_v1"]
    assert row["decode_error"] is None and row["schema_id"] == 1
    assert row["data"]["transaction_id"] == "t-1" and row["data"]["amount"] == "12.50"
    assert row["data"]["device_id"] is None  # unknown to v1: default of the reader


def test_v2_message(decoded):
    rows, _ = decoded
    row = rows["valid_v2"]
    assert row["decode_error"] is None and row["schema_id"] == 2
    assert row["data"]["transaction_id"] == "t-2" and row["data"]["device_id"] == "dev-9"


@pytest.mark.parametrize("name, error", [
    ("truncated_body", "AVRO_DECODE_FAILED"),
    ("plain_json", "BAD_MAGIC_BYTE"),
    ("unknown_schema_id", "UNKNOWN_SCHEMA_ID"),
    ("too_short", "MESSAGE_TOO_SHORT"),
])
def test_undecodable_message_has_an_error_and_null_data(decoded, name, error):
    rows, _ = decoded
    assert rows[name]["decode_error"] == error
    assert rows[name]["data"] is None


def test_schema_ids(decoded):
    rows, info = decoded
    assert rows["plain_json"]["schema_id"] is None  # no id behind a bad magic byte
    assert rows["unknown_schema_id"]["schema_id"] == UNKNOWN_ID
    assert info.known_ids == [1, 2] and info.unknown_ids == [UNKNOWN_ID]


def test_preloaded_schema_ids_give_the_same_result(spark, decoded):
    """schema_ids given (streaming jobs): no action on the input, same columns, same
    verdicts as the default mode, which reads the ids from the input."""
    rows, _ = decoded
    frame_df = spark.createDataFrame(
        [(name, bytearray(value)) for name, value in MESSAGES.items()], "name string, value binary")
    result, info = decode_kafka_values(frame_df, StubRegistry({1: WRITER_V1, 2: READER_V2}), READER_V2,
                                       schema_ids=[2, 1, 2])
    preloaded = {r["name"]: r for r in result.select("name", "schema_id", "decode_error", "data").collect()}
    assert preloaded == rows
    assert info.known_ids == [1, 2] and info.unknown_ids == []


def test_preloaded_schema_ids_unknown_id_and_streaming_input(spark, tmp_path):
    """An id outside the pre-loaded ones is UNKNOWN_SCHEMA_ID, an id the registry does not
    know is reported; and the decoding plan is accepted on a STREAMING DataFrame."""
    frame_df = spark.createDataFrame(
        [(name, bytearray(value)) for name, value in MESSAGES.items()], "name string, value binary")
    result, info = decode_kafka_values(frame_df, StubRegistry({1: WRITER_V1}), READER_V2, schema_ids=[1, 5])
    errors = {r["name"]: r["decode_error"] for r in result.select("name", "decode_error").collect()}
    assert errors["valid_v1"] is None and errors["valid_v2"] == "UNKNOWN_SCHEMA_ID"
    assert errors["unknown_schema_id"] == "UNKNOWN_SCHEMA_ID"
    assert info.known_ids == [1] and info.unknown_ids == [5]

    source = tmp_path / "messages"
    frame_df.write.parquet(str(source))
    stream = spark.readStream.schema(frame_df.schema).parquet(str(source))
    decoded_stream, _ = decode_kafka_values(stream, StubRegistry({1: WRITER_V1, 2: READER_V2}), READER_V2,
                                            schema_ids=[1, 2])
    query = (decoded_stream.select("name", "decode_error").writeStream.format("memory")
             .queryName("decode_preloaded_stream").option("checkpointLocation", str(tmp_path / "checkpoint"))
             .trigger(availableNow=True).start())
    query.awaitTermination()
    streamed = {r["name"]: r["decode_error"] for r in spark.table("decode_preloaded_stream").collect()}
    assert streamed["valid_v1"] is None and streamed["valid_v2"] is None
    assert streamed["plain_json"] == "BAD_MAGIC_BYTE" and streamed["truncated_body"] == "AVRO_DECODE_FAILED"


def test_permissive_from_avro_returns_a_struct_of_nulls(spark):
    """The trap itself: why decode_kafka_values tests every field, not only data IS NULL."""
    from pyspark.sql.avro.functions import from_avro

    frame_df = spark.createDataFrame([(bytearray(b"\x48ab"),)], "payload binary")
    row = frame_df.select(from_avro("payload", WRITER_V1, {"mode": "PERMISSIVE"}).alias("d")).collect()[0]
    assert row["d"] is not None
    assert all(value is None for value in row["d"].asDict().values())
