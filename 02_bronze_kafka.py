"""
Bronze layer — message-queue ingestion (Kafka / Kinesis / Event Hubs).

Pattern: an always-on Structured Streaming read from a broker. Offsets are
committed to the checkpoint, giving exactly-once delivery into Delta. The
stream restarts from the last committed offset after any failure.

Kafka shown; swap .format("kinesis") or Event Hubs connector as needed.
"""

import dlt
from pyspark.sql.functions import col, from_json, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

KAFKA_BOOTSTRAP = "{{secrets/ingest/kafka_brokers}}"

# Declare the wire schema explicitly — never infer on an unbounded stream.
EVENT_SCHEMA = StructType([
    StructField("order_id", StringType()),
    StructField("amount", DoubleType()),
    StructField("ts", TimestampType()),
])


@dlt.table(
    name="bronze_kafka_orders",
    comment="Raw exactly-once ingest from Kafka orders topic",
    table_properties={"quality": "bronze"},
)
def bronze_kafka_orders():
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", "orders")
        .option("startingOffsets", "latest")   # "earliest" for full backfill
        .option("kafka.security.protocol", "SASL_SSL")
        .option("maxOffsetsPerTrigger", 500000) # backpressure guardrail
        .option("failOnDataLoss", "false")
        .load()
    )
    return (
        raw.select(
            from_json(col("value").cast("string"), EVENT_SCHEMA).alias("data"),
            col("topic"),
            col("partition"),
            col("offset"),
            current_timestamp().alias("_ingested_at"),
        )
        .select("data.*", "topic", "partition", "offset", "_ingested_at")
    )
