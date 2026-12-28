# Spark in production: the big picture

## Two modes, one DataFrame API

```
BATCH      start → read a bounded chunk (e.g. "yesterday") → process → write → STOP
STREAMING  start → keep reading new data in small batches (every few s) → write → never stops
```

- **Batch**: our jobs. Started on a schedule, usually by an orchestrator
  (Airflow, Spark Operator, Databricks / EMR), which also runs jobs in order and retries them.
- **Streaming** (Structured Streaming): ONE application that runs all the time.
  The driver and executors stay alive and read Kafka every few seconds.
  It is not "start a job when data comes".
  Delay is seconds, not milliseconds: for "one event, answer now" use a plain Kafka consumer.

## The whole picture

```
 SOURCES                        PROCESSING                       TARGETS
 ───────                        ──────────                       ───────
 app DB (Postgres) ─CDC/export─┐
 Kafka (events) ───────────────┼─► data lake ──► Spark BATCH  ──► lake tables (gold)
 files from partners ──────────┘   (raw/clean)   nightly       ─► warehouse / DB
                                                 (Airflow)        (small results)

 Kafka (events) ────────────────────────────────► Spark STREAMING ─► lake tables, Kafka,
                                                  always running      dashboards
```

## Files ARE the main production format

- The #1 source AND target of Spark is **Parquet files in object storage** (the "data lake"),
  often with a table layer on top (Iceberg, Delta Lake = files that behave like tables).
- Spark does not read the app's live database directly: heavy scans would slow the app down.
  Data is copied to the lake first (nightly export, or CDC: Debezium → Kafka → lake).
- Databases, warehouses and Kafka are targets for **small results**,
  not for millions of rows.
- Parquet is an open Apache file format, not tied to any cloud: the same files work on
  AWS S3, Google Cloud Storage, Azure Blob / ADLS, HDFS, or a local disk.
- Our project is a small copy of this: `/data` on the PVC = the lake,
  `raw/` = bronze, `clean/` = silver, `reports/` + `reconciliation/` = gold.
