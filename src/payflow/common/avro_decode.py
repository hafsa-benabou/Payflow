"""Decode Confluent-framed Avro messages read from Kafka (Spark, no Python UDF).

Frame: magic byte 0 | schema id (4 bytes, big-endian) | Avro body.
Each message is decoded with its own WRITER schema (fetched by id) and projected
onto one READER schema (the latest version of the subject): Avro schema resolution
fills the fields a writer did not know (e.g. device_id = null for v1 messages).

A message that cannot be decoded is kept with data = null and a decode_error code:
    MESSAGE_TOO_SHORT   fewer than 5 bytes (no complete header)
    BAD_MAGIC_BYTE      first byte is not 0 (e.g. plain JSON)
    UNKNOWN_SCHEMA_ID   the registry does not know the schema id
    AVRO_DECODE_FAILED  the body does not match the writer schema (e.g. truncated)

PERMISSIVE trap: for a body it cannot read, Spark's from_avro does NOT return null
but a struct whose fields are ALL null. "data IS NULL" alone never sees the failure;
"every reader field is null" does (a real record always has its required fields,
e.g. transaction_id).
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Iterable

from payflow.common.pii import confluent_magic_col, confluent_payload_col, confluent_schema_id_col
from payflow.common.schema_registry import SchemaRegistry

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

MAGIC_HEX = "00"


@dataclass
class DecodeInfo:
    known_ids: list[int] = field(default_factory=list)
    unknown_ids: list[int] = field(default_factory=list)


def decode_kafka_values(df: DataFrame, registry: SchemaRegistry, reader_schema: str,
                        schema_ids: Iterable[int] | None = None) -> tuple[DataFrame, DecodeInfo]:
    """Add the columns schema_id, data (struct of the reader schema) and decode_error.

    schema_ids None (default): runs one small action (distinct schema ids of the
    input) to know which writer schemas to fetch. A batch DataFrame only (Bronze
    decodes inside foreachBatch).
    schema_ids given ("pre-loaded", e.g. the ids of every version of the subject,
    read at start-up): no action at all, so the input may be a STREAMING DataFrame;
    a message whose id is not among them, or that the registry does not know, is
    UNKNOWN_SCHEMA_ID.
    The returned DataFrame still carries the raw columns (value, payload): the
    caller must drop them before writing anything.
    """
    from pyspark.sql import functions as F
    from pyspark.sql.avro.functions import from_avro

    value = F.col("value")
    framed = df.select(
        "*",
        confluent_magic_col(value).alias("magic"),
        confluent_schema_id_col(value).alias("header_schema_id"),
        confluent_payload_col(value).alias("payload"),
    )
    well_framed = value.isNotNull() & (F.length(value) >= 5) & (F.col("magic") == MAGIC_HEX)

    preloaded = schema_ids is not None
    if preloaded:
        ids = sorted({int(schema_id) for schema_id in schema_ids})
    else:
        ids = sorted(
            row[0]
            for row in framed.where(well_framed & F.col("header_schema_id").isNotNull())
            .select("header_schema_id").distinct().collect()
        )
    info = DecodeInfo()
    options = {"mode": "PERMISSIVE", "avroSchema": reader_schema}
    # Typed null: from_avro of a null input is null, with the struct type of the reader schema.
    decoded = from_avro(F.lit(None).cast("binary"), reader_schema, options)
    branches = None
    for schema_id in ids:
        writer_schema = registry.schema_by_id(schema_id)
        if writer_schema is None:
            info.unknown_ids.append(schema_id)
            continue
        info.known_ids.append(schema_id)
        condition = well_framed & (F.col("header_schema_id") == schema_id)
        branch = from_avro(F.col("payload"), writer_schema, options)
        branches = F.when(condition, branch) if branches is None else branches.when(condition, branch)
    if branches is not None:
        decoded = branches.otherwise(decoded)

    if preloaded:
        # Any id outside the known ones (the input was not read: it can hold any id).
        unknown = ~F.col("header_schema_id").isin(info.known_ids) if info.known_ids else F.lit(True)
    else:
        unknown = F.col("header_schema_id").isin(info.unknown_ids) if info.unknown_ids else F.lit(False)
    data = F.col("data")
    # PERMISSIVE failure = struct with every field null (see the module docstring).
    reader_fields = [f["name"] for f in json.loads(reader_schema)["fields"]]
    all_fields_null = F.coalesce(*[data.getField(name).cast("string") for name in reader_fields]).isNull()
    result = framed.withColumn("data", decoded).withColumn(
        "decode_error",
        F.when(value.isNull() | (F.length(value) < 5), F.lit("MESSAGE_TOO_SHORT"))
        .when(F.col("magic") != MAGIC_HEX, F.lit("BAD_MAGIC_BYTE"))
        .when(F.col("header_schema_id").isNull() | unknown, F.lit("UNKNOWN_SCHEMA_ID"))
        .when(data.isNull() | all_fields_null, F.lit("AVRO_DECODE_FAILED")),
    ).withColumn(
        # data is null for EVERY message that could not be decoded.
        "data", F.when(F.col("decode_error").isNull(), data),
    ).withColumn(
        # A schema id is only meaningful behind a valid magic byte.
        "schema_id", F.when(well_framed, F.col("header_schema_id")),
    )
    return result, info
