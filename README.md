# Billing data pipeline

This project processes billing data with **Apache Spark**. It takes raw invoices with typical quality problems
(duplicates, missing fields, bad dates), cleans them, calculates monthly revenue, compares the invoices with a payment
provider's export and loads the results into **BigQuery**. A separate streaming job reads payment events from **Kafka**
and writes totals per minute into **PostgreSQL**. The Spark jobs run on **Kubernetes**, and **Airflow** orchestrates
the batch part. All data is generated, no real customer data is used.

## Technologies

- **Language and build:** Java 21, Maven, JUnit 5
- **Processing:** Apache Spark 4.2.1 (DataFrame API, Structured Streaming)
- **Messaging:** Apache Kafka
- **Storage:** Parquet, PostgreSQL, Google BigQuery
- **Orchestration:** Apache Airflow
- **Infrastructure:** Kubernetes (kind), Docker

## How it works

```mermaid
flowchart LR
    G[Generate invoices] --> C[Clean and validate]
    C --> R[Monthly revenue]
    C --> X[Reconcile with provider]
    C --> B[(BigQuery)]
    R --> B
    K[Kafka payment events] --> S[Spark streaming] --> P[(Postgres)]
```

The batch jobs run on Kubernetes and are orchestrated by Airflow:

![The batch pipeline in Airflow, all tasks green](docs/images/billing-pipeline.png)

### Infrastructure

```mermaid
flowchart LR
    DEV["Developer machine<br/>Maven, kubectl, IntelliJ"]
    subgraph SERVER["Linux server with Docker"]
        subgraph KIND["Kubernetes cluster (kind)"]
            subgraph NSA["namespace: airflow"]
                AF["Airflow"]
            end
            subgraph NSS["namespace: spark"]
                PROD["Payment event producer"]
                DRV["Spark driver pod"]
                EXE["Spark executor pods"]
                VOL[("Shared volume<br/>CSV and Parquet files")]
                HIS["Spark History Server"]
            end
        end
        KAF[("Kafka<br/>3 brokers")]
        PG[("PostgreSQL")]
    end
    subgraph GCP["Google Cloud (GCP)"]
        BQ[("BigQuery")]
    end

    DEV -->|"images, deployments, jobs"| KIND
    AF -->|"spark-submit"| DRV
    DRV -->|"runs tasks on"| EXE
    EXE <--> VOL
    HIS -->|"reads event logs"| VOL
    PROD --> KAF
    KAF --> EXE
    DRV -->|"totals per minute"| PG
    EXE -->|"load"| BQ
```

Kafka and PostgreSQL run as Docker containers next to the Kubernetes cluster, not inside it.

## Highlights

### Batch processing with Spark
- Reads raw files with explicit schemas. Invalid rows are not dropped silently: they are kept with a reject reason.
- Removes duplicate invoices with a window function and handles money as decimals, never as floating point numbers.
- Joins the small tax table with a broadcast join, which avoids moving the invoices between machines.
- Finds missing records and different amounts or statuses with a full outer join against the provider's export.

### Streaming with Kafka
- Counts payments per currency in 1-minute windows, based on the time of the payment, not the time of arrival.
- Waits 2 minutes for late events (watermark) before a window is written.
- Continues from a checkpoint after a restart. Writes to PostgreSQL are upserts, so a repeated batch adds no duplicates.

### Warehouse in BigQuery
- The invoice table is partitioned by date and clustered by country and currency.
- Running the load again does not duplicate data.
- Revenue is also calculated in SQL, and a query compares it with the Spark report.
- The load job uses a service account with access only to what it needs.

### Operations and testing
- Jobs are submitted to Kubernetes with `spark-submit`. The History Server shows the Spark UI of finished jobs.
- Unit tests cover the transformations, and an end-to-end test checks the results against the planted defects.

## Read more

- [How to run](docs/running.md): every job, locally and on Kubernetes
- [Design notes](docs/design.md): BigQuery decisions and known limitations
- [BigQuery setup](gcp/setup.md)
- Spark notes: [execution models](docs/notes/01-execution-models.md),
  [Spark on Kubernetes](docs/notes/02-spark-on-k8s-flow.md),
  [Spark in production](docs/notes/03-spark-in-production.md),
  [Structured Streaming](docs/notes/04-structured-streaming.md)
