"""
Gold layer — curated business tables.

Two proven patterns shown:
  1. Streaming aggregation (real-time metrics).
  2. CDC upsert via apply_changes (SCD Type 1/2) for database replication
     sources — handles inserts, updates, deletes and out-of-order events.
"""

import dlt
from pyspark.sql.functions import col, sum as _sum, count, window

# --- Pattern 1: live rolling metrics -----------------------------------------
@dlt.table(name="gold_orders_5min", comment="Revenue per 5-min tumbling window")
def gold_orders_5min():
    return (
        dlt.read_stream("silver_orders")
        .withWatermark("ts", "10 minutes")
        .groupBy(window(col("ts"), "5 minutes"))
        .agg(_sum("amount").alias("revenue"), count("*").alias("order_count"))
        .select("window.start", "window.end", "revenue", "order_count")
    )


# --- Pattern 2: CDC upsert (database replication) ----------------------------
# Bronze stream carries change events with an operation + sequence column.
dlt.create_streaming_table("gold_customers")

dlt.apply_changes(
    target="gold_customers",
    source="bronze_customers_cdc",
    keys=["customer_id"],
    sequence_by=col("_commit_ts"),     # orders out-of-order events correctly
    apply_as_deletes=col("op") == "DELETE",
    except_column_list=["op", "_commit_ts"],
    stored_as_scd_type=1,              # use 2 for full history tracking
)
