# Spark Learning Project: Plan

## About me and the goal
I am a senior Java / backend engineer (11+ years). I know Java, Spring Boot, Kafka, Kubernetes, PostgreSQL, and AWS. I work in the billing / financial data domain. I have no experience with Apache Spark.

This project is for learning. I want to understand how Spark works and learn the right way to use it, not just a way that works. Treat me as an experienced Java developer who is new to Spark. Short analogies to Java Streams or Spring are welcome. English is not my native language, so use simple, clear wording in code comments, docs, and replies.

## What we are building
A Billing Batch Pipeline with Apache Spark. One project that grows over time.

Phases:
1. Phase 1: Batch pipeline in local mode (`local[*]`) on my machine.
2. Phase 2: Same jobs in cluster mode on my Linux server, which already has Kubernetes (`spark-submit` with `k8s://`, container image, RBAC).
3. Phase 3: Billing reconciliation (compare internal invoices with a "provider export": joins, shuffle, data skew, Spark UI).
4. Phase 4: Streaming with Kafka and Structured Streaming.
5. Phase 5: Apache Airflow (on kind) orchestrates the batch jobs.

Design so later phases can be added without a rewrite. Implement only what the current phase needs.

## Technical decisions
- Java 21, Maven, single module for now.
- Apache Spark 4.x with Scala 2.13 artifacts (e.g. `spark-sql_2.13`). Always check the current stable version on the official Spark site / Maven Central. Do not guess versions. Chosen: **Spark 4.2.1** (since 2026-12-28; was 4.3.0). The BigQuery connector has no 4.3 build (see [BIGQUERY_PLAN.md](BIGQUERY_PLAN.md)).
- DataFrame / Dataset API only. No RDD API.
- No Spring / Spring Boot. Plain Java `main` methods. Spark has its own lifecycle and dependencies, and Spring only adds classpath conflicts.
- Tests: JUnit 5 with a local `SparkSession`.
- Config: keep it simple (properties file or system properties).
- Spark dependency scope is switchable with a Maven property (default `compile` for local runs, `provided` for cluster builds). Fat jar (Maven Shade or equivalent) is prepared for Phase 2.
- Logging: Log4j2 with a small `log4j2.properties` that reduces Spark noise.

## Best practices to follow (explain briefly where used)
- Explicit schemas. No `inferSchema` in main code.
- Money as `DecimalType(18,2)`, never `double`.
- Prefer built-in functions (`org.apache.spark.sql.functions`) over UDFs and Java lambdas.
- Store data as Parquet, not CSV.
- Keep transformation logic in pure methods (`Dataset<Row> -> Dataset<Row>`), separate from I/O, so it is easy to unit test.
- One `SparkSession` created in one place (a small factory).
- Data layout (bronze / silver / gold):
  - `data/raw/` generated CSV/JSON, intentionally messy
  - `data/clean/` validated, typed, Parquet
  - `data/reports/` aggregated, Parquet

## Domain and data (Phase 1)
Invoices (generated, about 100k to 1M rows, size configurable):
`invoice_id`, `customer_id`, `country`, `currency`, `issue_date`, `amount_net`, `status`

Reference data: small `tax_rates` CSV (country -> tax rate).

The data generator is plain Java (no Spark) and makes deliberately dirty data: duplicate `invoice_id`, null/empty required fields, negative or zero amounts, invalid currency/country codes, bad date formats, future dates.

## Planned jobs (Phase 1, NOT implemented yet)
1. `GenerateDataJob`: creates raw files.
2. `CleanInvoicesJob`: reads raw data with an explicit schema, validates, removes duplicates, writes clean Parquet. Invalid rows go to `rejected/` with a reject reason column.
3. `MonthlyRevenueJob`: reads clean data, joins tax rates, computes gross amount, aggregates by month, country, and currency. Writes Parquet reports.

Each job has its own `main`, takes input/output paths as arguments (with defaults), and logs simple row counts.

## Tests (planned)
- Unit tests for pure transformation methods using small in-memory Datasets.
- One simple end-to-end test (generate small data -> clean -> report) in a temp directory.

## Known pitfall
On Java 17+, Spark can fail with `InaccessibleObjectException` because of module access. Needed `--add-opens` JVM options must be set for Maven Surefire, for running jobs from Maven (`exec-maven-plugin`), and documented for an IntelliJ IDEA run configuration. The options are taken from `extraJavaTestArgs` in the official Spark 4.2.1 `pom.xml`.

## Out of scope for now
Kubernetes, Docker image, Kafka, streaming, Spring, Delta/Iceberg, Databricks, CI/CD. We discuss these in later steps.

## How we work together
- Step by step, not everything in one shot. Propose a plan, wait for my OK, then build.
- **The goal is that I understand, not only that it works.** Split each plan step into small sub-steps. For each one: say what and why, show the command, explain it briefly, wait for my OK, run it, explain the result. An OK for a plan step is not an OK to run all of it at once. Once I say I understand a flow (or ask for less detail), run the remaining commands of the step and give a short review.
- The project must build (`mvn clean verify`) before a step is called done.
- Code is short, clear, and focused on learning. Comments explain why, especially where Spark differs from normal Java (lazy evaluation, actions, shuffle).
- If unsure about a version, API, or config, check the official documentation. Do not guess.
- Point out trade-offs, common mistakes, and better or more current ways, even if I did not ask.

## Current status
(Update this section after each step.)
- [x] Skeleton created
- [x] Phase 1: data generator (`GenerateDataJob` → `data/raw/invoices/`, `data/raw/tax_rates/`)
- [x] Phase 1: CleanInvoicesJob (`data/clean/invoices/`, `data/rejected/invoices/` with `reject_reason`)
- [x] Phase 1: MonthlyRevenueJob (`data/reports/monthly_revenue/`: ISSUED + PAID, tax rounded per invoice, broadcast join)
- [x] Phase 2 prep: Kubernetes lab ready (kind, 1 node, on the Linux server; kubectl + SSH tunnel from the Mac; IntelliJ connected; cluster is clean)
- [x] Phase 2 step 1: namespace `spark` + ServiceAccount `spark-driver` + namespaced Role/RoleBinding (`k8s/spark-rbac.yaml`, applied)
- [x] Phase 2 step 2: image `billing-spark:0.1` (`apache/spark:4.3.0-java21-scala` + jar at `/opt/spark/app/billing-spark.jar`), built on ast-lab and loaded with `kind load` on the server (`k8s/build-image.sh`)
- [x] Phase 2 step 3a: `spark-submit` in cluster mode: HelloSparkJob ran on kind (1 driver + 2 executor pods, image `billing-spark:0.2`). `SparkSessionFactory.create` sets `local[*]` only when spark-submit gave no master
- [x] Phase 2 step 3b: the data jobs on the cluster (with the step 4 volume)
- [x] Phase 2 step 4: PVC `billing-data` (`k8s/billing-data-pvc.yaml`, local-path, RWO) mounted at `/data` in driver + executors by `k8s/submit.sh`; IntelliJ configs `GenerateDataJob/CleanInvoicesJob/MonthlyRevenueJob on kind`; all 3 jobs ran on kind, results in `/data/{raw,clean,rejected,reports}`

- [x] Phase 3 step 3.1: provider export (`data/raw/provider_export/`, own format: `provider_ref`, `amount_minor` in cents, states OPEN/SETTLED/VOID) written by GenerateDataJob from valid invoices, with ~1% each of MISSING_AT_PROVIDER, MISSING_INTERNAL, AMOUNT_MISMATCH, STATUS_MISMATCH (`Discrepancy`)
- [x] Phase 3 step 3.2: ReconcileJob (`data/reconciliation/discrepancies` + `summary`): full outer SortMergeJoin on invoice_id (Exchange on both sides), results `ReconResult`; 1M rows: counts equal the planted discrepancies; image `billing-spark:0.4`, IntelliJ config `ReconcileJob on kind`
- [x] Phase 3 step 3.3: event log + History Server (`k8s/history-server.yaml`, Deployment + Service on the same PVC; jobs write `/data/spark-events` via `k8s/submit.sh`; UI: IntelliJ `Spark History UI` → http://localhost:18080)
- [~] Phase 3 step 3.4: data skew experiment (hot customer, AQE skew join vs salting): skipped on purpose (big picture understood; can be done later)

- [x] Phase 4 step 4.1: infrastructure: Kafka topic `billing.payment.v1` (3 partitions, RF 3; auto-create is off on this Kafka), Postgres table `lab.payments_per_minute` in `play_db` (`sql/lab_payments_per_minute.sql`), K8s Secret `billing-postgres`, pod template `k8s/pod-template.yaml` (hostAliases ast-lab → 172.24.0.1, used by `k8s/submit.sh`)
- [x] Phase 4 step 4.2: PaymentEventProducer (plain Java, kafka-clients 3.9.2 = Spark's version): JSON events keyed by invoice_id, ~5% late by 30 s..3 min; IntelliJ `PaymentEventProducer on kind` (50/s for 15 min); image `billing-spark:0.5`
- [x] Phase 4 step 4.3: PaymentsStreamJob (Structured Streaming: Kafka → `from_json` + `try_cast` → watermark 2 min → 1-minute windows per currency → append mode, 10 s trigger → `foreachBatch` JDBC UPSERT into `lab.payments_per_minute`; checkpoint `/data/checkpoints/payments`). On kind: windows written ~3 min after start (window + watermark); stop + start resumed from the checkpoint and wrote the windows that were still open. IntelliJ `PaymentsStreamJob on kind` / `Stop PaymentsStreamJob on kind`; image `billing-spark:0.6`

- [x] Phase 5 step 5.1: Airflow 3.2.2 on kind (official Helm chart 1.22.0, namespace `airflow`, `k8s/airflow-values.yaml`, `k8s/install-airflow.sh`, `LocalExecutor`, the chart's own Postgres: fine for learning only). IntelliJ `Airflow on kind` / `Airflow UI` → http://localhost:18088
- [x] Phase 5 step 5.2: hello DAG (`airflow/dags/hello_dag.py`) baked into image `billing-airflow:0.1` (`airflow/Dockerfile`), set in `k8s/airflow-values.yaml`; ran green from the UI
- [x] Phase 5 step 5.3: practice DAG (`airflow/dags/practice_dag.py`, image `billing-airflow:0.3`): retries, fix through an Airflow Variable (`practice_ok`), clear a failed task, cron schedule with `catchup=False`, run date `{{ ds }}` / `{{ ts }}`; switched off afterwards
- [x] Phase 5 step 5.4: Role/RoleBinding in namespace `spark` for ServiceAccount `airflow/airflow-scheduler` (`k8s/airflow-rbac.yaml`, applied); test DAG `pod_test` started a pod in `spark` and read its log (image `billing-airflow:0.4`)
- [~] Phase 5 step 5.5: `HelloSparkJob` from a DAG ran green (`airflow/dags/hello_spark_dag.py`: `KubernetesPodOperator` launcher runs `spark-submit`). `spark-driver` needed two more rights to submit from inside the cluster (`k8s/spark-rbac.yaml`). The test that a failed driver turns the task red was skipped on purpose: still unverified
- [x] Phase 5 step 5.6: `billing_pipeline` DAG (`airflow/dags/billing_pipeline_dag.py`, image `billing-airflow:0.6`): `generate → clean → [revenue, reconcile]`, `{{ ds }}` as asOfDate, `max_active_runs=1`, manual start (`schedule=None`). All four green; CleanInvoices and Reconcile counts and the report row count equal the manual runs
- [ ] Phase 5 step 5.7 (optional): `KubernetesExecutor`, `SparkKubernetesOperator` or Git-Sync
- The streaming job stays outside Airflow (it never finishes). `k8s/submit.sh` stays for manual runs.

- [ ] Phase 6: load into BigQuery (own GCP account). Detailed plan with its own phases 1-8: [BIGQUERY_PLAN.md](BIGQUERY_PLAN.md). Its Phase 1 is done (2026-12-28): dataset `billing_dw`, 4 tables (`sql/bigquery/`), service account `billing-bq-loader` without a key (`gcp/setup.md`). `LoadToBigQueryJob` loads `invoices`, `rejected_invoices`, `tax_rates`, also from the DAG `billing_pipeline` (images 0.8, Secret `gcp-bq-sa`). Next: its Phase 4 (revenue in SQL).
  - [x] Whole project moved to Spark 4.2.1 (2026-12-28): image `billing-spark:0.7`, `billing-airflow:0.7`. All tests pass; `billing_pipeline` green with the same counts as on 4.3.0; History Server reads the old event logs; streaming job writes windows from a fresh checkpoint (the 4.3 one is kept at `/data/checkpoints/payments-4.3.bak`).

Design notes:
- `tax_rates` is read from `data/raw/` by both CleanInvoicesJob and MonthlyRevenueJob (`ReferenceReader`). It is trusted
  reference data, so it is not copied to `clean/`. Later it could move to its own `data/reference/` folder.
