"""
Bronze layer — Auto Loader continuous file ingestion.

Pattern: cloud storage files (S3/ADLS/GCS) landing 24x7 are picked up
incrementally and idempotently. Auto Loader tracks which files it has seen
in a checkpoint, so restarts never reprocess. File notification mode scales
to millions of files/day without listing the whole directory.

Run as a Lakeflow Declarative Pipeline (continuous mode) or as a standalone
Structured Streaming job with availableNow=False for always-on.
"""

import dlt
from pyspark.sql.functions import col, current_timestamp, input_file_name

# ---- Source config: one entry per upstream system ---------------------------
SOURCES = {
    "orders": {
        "path": "s3://landing-zone/orders/",
        "format": "json",
        "schema_hints": "order_id STRING, amount DOUBLE, ts TIMESTAMP",
    },
    "clickstream": {
        "path": "s3://landing-zone/clickstream/",
        "format": "json",
        "schema_hints": "session_id STRING, event STRING, ts TIMESTAMP",
    },
    "inventory": {
        "path": "s3://landing-zone/inventory/",
        "format": "csv",
        "schema_hints": "sku STRING, qty INT, ts TIMESTAMP",
    },
}


def make_bronze(name: str, cfg: dict):
    @dlt.table(
        name=f"bronze_{name}",
        comment=f"Raw continuous ingest from {name}",
        table_properties={"quality": "bronze", "pipelines.reset.allowed": "false"},
    )
    def _bronze():
        return (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", cfg["format"])
            # File notification mode = event-driven, no costly dir listing
            .option("cloudFiles.useNotifications", "true")
            # Schema evolution: new columns are captured, not dropped
            .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
            .option("cloudFiles.schemaHints", cfg["schema_hints"])
            .option("cloudFiles.schemaLocation", f"/schemas/{name}")
            # Rescue malformed/extra data instead of failing the stream
            .option("cloudFiles.rescuedDataColumn", "_rescued_data")
            .load(cfg["path"])
            .select(
                "*",
                input_file_name().alias("_source_file"),
                current_timestamp().alias("_ingested_at"),
            )
        )


for _name, _cfg in SOURCES.items():
    make_bronze(_name, _cfg)
