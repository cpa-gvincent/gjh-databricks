# Real-Time Multi-Source Ingestion (Databricks)

A 24x7 continuous ingestion system built on Databricks' tested patterns:
**Auto Loader** + **Structured Streaming** + **Lakeflow Declarative Pipelines**
(formerly Delta Live Tables), landing in a Delta Lake **medallion architecture**.

## Why this design

| Requirement | Mechanism |
|---|---|
| Ingest from many systems | Auto Loader (files) + Kafka/Kinesis streams + CDC connectors |
| Run continuously 24x7 | `continuous: true` pipeline; streams restart from checkpoint |
| Never lose / never duplicate | Checkpointed offsets → exactly-once into Delta |
| Handle schema drift | Auto Loader `schemaEvolutionMode=addNewColumns` |
| Enforce quality live | DLT `expect` / `expect_or_drop` contracts |
| Database replication | `apply_changes` CDC upserts (SCD 1 or 2) |
| Survive bad data | `rescuedDataColumn` + `failOnDataLoss=false` |

## Flow

```
S3/ADLS files ─┐
Kafka/Kinesis ─┼─► BRONZE (raw) ─► SILVER (clean+dedup+QA) ─► GOLD (metrics/CDC)
DB CDC stream ─┘
```

## Deploy

```bash
# 1. Upload pipeline files to your workspace repo / workspace path
databricks workspace import-dir ./pipelines /Workspace/ingestion/pipelines

# 2. Create the pipeline
databricks pipelines create --json @config/pipeline.json

# 3. Start it (continuous mode keeps it running 24x7)
databricks pipelines start-update --pipeline-id <id>
```

## Operating 24x7

- **Continuous mode** keeps every stream alive; failed flows auto-retry with backoff.
- **Autoscaling (ENHANCED)** adds/removes workers with load — no manual tuning.
- **`maxOffsetsPerTrigger` / file-notification mode** provide backpressure so spikes don't overwhelm the cluster.
- **Email alerts** fire on update/flow failure.
- **Checkpoints** (managed automatically by DLT) guarantee restart-from-last-position.
- Set `pipelines.reset.allowed=false` on Bronze so a full refresh can't wipe raw history.

## Customizing

- Add a source: append an entry to `SOURCES` in `01_bronze_autoloader.py` or a new Kafka table in `02_bronze_kafka.py`.
- Tighten quality: add `@dlt.expect_or_drop` rules in the Silver layer.
- Full history: change `stored_as_scd_type=1` to `2` in the Gold CDC block.

## Note on the governance video

The requested YouTube source (`UNXAUc9gG-4`) could not be retrieved — YouTube
watch URLs reliably fail to fetch, and no transcript was available. Supply a
transcript and the governance controls (Unity Catalog lineage, access policies,
tagging) can be wired into this pipeline as a dedicated layer.
