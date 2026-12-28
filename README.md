# billing-spark

A billing batch pipeline with Apache Spark 4.2.1 (Java 21, Maven, DataFrame API).
Full plan and rules: [docs/PLAN.md](docs/PLAN.md). Current state: the batch pipeline and reconciliation run on Kubernetes and Airflow, a streaming job reads payment events from Kafka, and the results are loaded into BigQuery (see [BigQuery](#bigquery)).

## Requirements
JDK 21 and Maven. If your default `java` is another version:

    export JAVA_HOME=$(/usr/libexec/java_home -v 21)

## Build and test

    mvn clean verify

This also builds a fat jar `target/billing-spark-1.0-SNAPSHOT-fat.jar` (for Phase 2).
For a small jar without Spark (cluster use): `mvn clean package -Dspark.scope=provided`.

## Run HelloSparkJob

    mvn compile exec:exec

It runs in a new JVM with the needed `--add-opens` options (file `spark-jvm.args`).
Other jobs: `mvn compile exec:exec -Dexec.mainClass=dev.learning.billingspark.jobs.<Job> -Djob.args="arg1 arg2"`.

## Generate raw data

    mvn compile exec:exec -Dexec.mainClass=dev.learning.billingspark.jobs.GenerateDataJob -Djob.args="data/raw 1000000 42"

Args (all optional): output folder, number of rows (default 100000), random seed (default 42), asOfDate (default today, e.g. `2026-12-01`). The same seed and asOfDate always give the same files.
It writes `data/raw/invoices/invoices.csv` (about 7% of rows are dirty on purpose) and `data/raw/tax_rates/tax_rates.csv`,
and logs how many rows have each kind of defect.

## Clean the data

    mvn compile exec:exec -Dexec.mainClass=dev.learning.billingspark.jobs.CleanInvoicesJob -Djob.args="data/raw data/clean data/rejected 2026-12-22"

Args (all optional): raw folder, clean folder, rejected folder, asOfDate (default today; use the same date as for the generator).
Valid rows go to `data/clean/invoices/` (typed Parquet). Bad rows go to `data/rejected/invoices/` (original text + `reject_reason`).
The logged counts equal the generator's counts (`OK` = `NONE`, every other reason = the same defect).

## Monthly revenue report

    mvn compile exec:exec -Dexec.mainClass=dev.learning.billingspark.jobs.MonthlyRevenueJob

Args (all optional): clean folder, raw folder (for `tax_rates`), reports folder.
Reads `data/clean/invoices/`, keeps ISSUED and PAID invoices, adds tax (rounded per invoice) and writes revenue
per month, country and currency to `data/reports/monthly_revenue/` (one Parquet file).
The small tax table is broadcast, so the invoices are not shuffled for the join.

## Spark UI
The UI is a web server inside the driver: it lives only while the SparkSession is alive (http://localhost:4040,
or 4041, 4042... if the port is busy). Our jobs finish in seconds, so ask the job to wait before it stops:

    mvn compile exec:exec -Dexec.mainClass=dev.learning.billingspark.jobs.CleanInvoicesJob -Dspark.ui.wait=120

The job logs the UI address and waits 120 seconds after its work is done. In IntelliJ, add `-Dspark.ui.wait=120`
to the VM options.

## Explain the plan

    mvn compile exec:exec -Dexec.mainClass=dev.learning.billingspark.jobs.MonthlyRevenueJob -Dspark.job.explain=true

Prints the plan of the job's main Dataset before it runs, like `EXPLAIN` in SQL (nothing extra is executed).
Look for `Exchange` (= shuffle), the join type (`BroadcastHashJoin` / `SortMergeJoin`) and the `Scan` lines.
The Spark UI SQL tab (with `-Dspark.ui.wait=120`) shows the final plan with real row counts, like `EXPLAIN ANALYZE`.

## IntelliJ IDEA run configuration
Spark needs extra JVM options on Java 17+, or you get `InaccessibleObjectException`.
Run configuration: main class `dev.learning.billingspark.jobs.HelloSparkJob`, JDK 21. Put this in **VM options**
(copied from `extraJavaTestArgs` in the Spark 4.2.1 `pom.xml`):

    -XX:+IgnoreUnrecognizedVMOptions --add-modules=jdk.incubator.vector --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.lang.invoke=ALL-UNNAMED --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED --add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED --add-opens=java.base/jdk.internal.ref=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/sun.nio.cs=ALL-UNNAMED --add-opens=java.base/sun.security.action=ALL-UNNAMED --add-opens=java.base/sun.util.calendar=ALL-UNNAMED -Dio.netty.tryReflectionSetAccessible=true --enable-native-access=ALL-UNNAMED -XX:+EnableDynamicAgentLoading

Do the same for JUnit run configurations (Run > Edit Configurations > Edit configuration templates > JUnit).
Because the Spark dependency has the switchable scope, set `spark.scope` back to `compile` in IDE runs (it is the default).

## BigQuery

The pipeline output is also loaded into BigQuery (dataset `billing_dw`, location `EU`). Setup and run commands:
[gcp/setup.md](gcp/setup.md). Table definitions: [sql/bigquery/](sql/bigquery/).

    clean, rejected, tax_rates --LoadToBigQueryJob clean--> invoices, rejected_invoices, tax_rates
    monthly_revenue report     --LoadToBigQueryJob report-> spark_monthly_revenue
    invoices + tax_rates       --SQL view----------------> v_monthly_revenue

### Design decisions

- **ELT for revenue.** Spark cleans and validates the data before loading. BigQuery computes revenue with SQL from the
  loaded tables. `11_compare_revenue.sql` fails if this differs from the Spark report in any row or column. It is run
  by hand, not by the DAG.
- **Partitioning.** `invoices` is partitioned by `issue_date`: a query that filters on the date reads only those days.
  Daily partitions are very small for this data volume; monthly partitions are likely the better choice.
- **Clustering.** `invoices` is clustered by `country, currency`: rows are sorted by these columns inside each
  partition, so filters on them can skip blocks. The effect may not be visible on small tables.
- **Schema.** SQL DDL defines the tables, Spark only writes rows. Money is `NUMERIC(18,2)`, never `FLOAT64`.
- **Re-runs do not duplicate data.** `invoices`, `tax_rates` and `spark_monthly_revenue` are fully overwritten,
  because every run is a full snapshot (invoice dates depend on the run date, so replacing only some partitions would
  leave old rows). `rejected_invoices` replaces only the partition of the run date, so history stays.
  Known gap (not tested): a re-run with no rejected rows probably keeps that day's old rows.
- **Direct write** (Storage Write API): no GCS bucket, less access to grant. Indirect write (files in GCS, then a free
  load job) is the alternative; it is not implemented here.
- **Spark 4.2.1.** The BigQuery connector has no build for Spark 4.3.
- **Access.** Service account `billing-bq-loader`: `bigquery.jobUser` on the project, `bigquery.dataEditor` on
  `billing_dw` only. Pods on kind use a JSON key from a Kubernetes Secret; the Mac uses impersonation without a key.
  In production, use Workload Identity Federation instead of a key.
- **Cost.** Queries are billed by bytes read (at least 10 MB per table): use `--dry_run` to check first and
  `--maximum_bytes_billed` to cap a query. `rejected_invoices` partitions expire after 90 days. `invoices` has no
  expiry, because old invoice dates would be deleted right after loading. The budget alert warns but does not stop spending.
