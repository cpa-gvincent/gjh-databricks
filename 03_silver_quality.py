"""
Silver layer — cleaned, deduplicated, quality-enforced.

Pattern: streaming read from Bronze, apply DLT expectations (data quality
contracts). Rows failing critical rules are dropped and counted; the pipeline
keeps running 24x7. Watermarked dedup removes duplicates from at-least-once
sources without unbounded state growth.
"""

import dlt
from pyspark.sql.functions import col

@dlt.table(name="silver_orders", comment="Clean, deduped orders")
@dlt.expect_or_drop("valid_id", "order_id IS NOT NULL")
@dlt.expect_or_drop("positive_amount", "amount > 0")
@dlt.expect("recent", "ts > current_timestamp() - INTERVAL 7 DAYS")  # warn-only
def silver_orders():
    return (
        dlt.read_stream("bronze_orders")
        .withWatermark("_ingested_at", "1 hour")
        .dropDuplicates(["order_id", "_ingested_at"])
        .select(
            col("order_id"),
            col("amount").cast("decimal(18,2)"),
            col("ts"),
            col("_ingested_at"),
        )
    )
