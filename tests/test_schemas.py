"""Tests of the Avro contracts, without Kafka nor Schema Registry (fastavro only)."""

from __future__ import annotations

import io
import json
import uuid
from datetime import datetime

import pytest
from fastavro import parse_schema, schemaless_reader, schemaless_writer
from fastavro.read import SchemaResolutionError
from fastavro.validation import ValidationError, validate

from generator.config import SCHEMA_FILES, SCHEMAS_DIR
from generator.scenarios import TransactionGenerator

INCOMPATIBLE_FILE = SCHEMAS_DIR / "examples" / "transaction_v2_incompatible.avsc"

V1_FIELDS = [
    "transaction_id", "event_time", "card_pan", "customer_id", "merchant_id", "mcc", "channel",
    "city", "country", "latitude", "longitude", "amount", "currency", "status",
    "is_fraud_injected", "fraud_type_injected", "anomaly_type_injected",
]


def load(path):
    return json.loads(path.read_text(encoding="utf-8"))


@pytest.fixture(scope="module")
def schemas():
    return {
        "v1": parse_schema(load(SCHEMA_FILES["v1"])),
        "v2": parse_schema(load(SCHEMA_FILES["v2"])),
        "incompatible": parse_schema(load(INCOMPATIBLE_FILE)),
    }


def generate(schema_version: str, n: int = 3000):
    generator = TransactionGenerator(seed=3, rate=10, schema_version=schema_version)
    start = 1_797_465_600_000
    return [generator.next_event(start + i * 100) for i in range(n)]


@pytest.mark.parametrize("version", ["v1", "v2"])
def test_record_and_every_field_are_documented(version):
    raw = load(SCHEMA_FILES[version])
    assert raw["name"] == "Transaction" and raw["namespace"] == "ma.payflow.payments"
    assert raw["doc"].strip()
    for field in raw["fields"]:
        assert field.get("doc", "").strip(), f"field {field['name']} has no doc"


def test_v1_fields_follow_the_data_model():
    assert [f["name"] for f in load(SCHEMA_FILES["v1"])["fields"]] == V1_FIELDS


def test_v2_is_v1_plus_an_optional_device_id():
    v1 = load(SCHEMA_FILES["v1"])["fields"]
    v2 = load(SCHEMA_FILES["v2"])["fields"]
    assert v2[:-1] == v1
    assert v2[-1]["name"] == "device_id"
    assert v2[-1]["type"] == ["null", "string"] and v2[-1]["default"] is None


@pytest.mark.parametrize("version", ["v1", "v2"])
def test_every_generated_record_is_valid(schemas, version):
    records = generate(version)
    for record in records:
        assert validate(record, schemas[version], raise_errors=True)
    assert all(("device_id" in r) == (version == "v2") for r in records)
    if version == "v2":
        assert all(r["device_id"].startswith("dev-") for r in records)


def test_float_amount_is_refused_by_the_contract(schemas):
    record = dict(generate("v1", n=1)[0], amount=149.9)
    assert validate(record, schemas["v1"], raise_errors=False) is False
    with pytest.raises(ValidationError):
        validate(record, schemas["v1"], raise_errors=True)


def test_missing_required_field_is_refused(schemas):
    record = dict(generate("v1", n=1)[0])
    del record["amount"]
    assert validate(record, schemas["v1"], raise_errors=False) is False


def write_v1(schemas, record) -> io.BytesIO:
    buffer = io.BytesIO()
    schemaless_writer(buffer, schemas["v1"], record)
    buffer.seek(0)
    return buffer


def test_v2_reader_reads_v1_data_with_null_device_id(schemas):
    """BACKWARD compatibility: data written with v1, read with v2 as reader schema."""
    record = generate("v1", n=1)[0]
    decoded = schemaless_reader(write_v1(schemas, record), schemas["v1"], schemas["v2"])
    assert decoded["device_id"] is None
    # Logical types come back as Python objects; the values are unchanged.
    assert decoded["transaction_id"] == uuid.UUID(record["transaction_id"])
    assert isinstance(decoded["event_time"], datetime)
    assert int(decoded["event_time"].timestamp() * 1000) == record["event_time"]
    for name in V1_FIELDS:
        if name not in ("transaction_id", "event_time"):
            assert decoded[name] == record[name]


def test_incompatible_schema_cannot_read_v1_data(schemas):
    """Why the registry refuses it: no default value to fill device_id for old data."""
    record = generate("v1", n=1)[0]
    with pytest.raises(SchemaResolutionError):
        schemaless_reader(write_v1(schemas, record), schemas["v1"], schemas["incompatible"])
