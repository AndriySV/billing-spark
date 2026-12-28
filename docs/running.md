# How to run

## Requirements
JDK 21 and Maven. If your default `java` is another version:

    export JAVA_HOME=$(/usr/libexec/java_home -v 21)

## Build and test

    mvn clean verify

This also builds a fat jar `target/billing-spark-1.0-SNAPSHOT-fat.jar`.
For a small jar without Spark (cluster use): `mvn clean package -Dspark.scope=provided`.

## Run HelloSparkJob

    mvn compile exec:exec

It runs in a new JVM with the needed `--add-opens` options (file `spark-jvm.args`).
Other jobs: `mvn compile exec:exec -Dexec.mainClass=dev.learning.billingspark.jobs.<Job> -Djob.args="arg1 arg2"`.

## Generate raw data

    mvn compile exec:exec -Dexec.mainClass=dev.learning.billingspark.jobs.GenerateDataJob -Djob.args="data/raw 1000000 42 2026-12-22"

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

## Reconciliation

    mvn compile exec:exec -Dexec.mainClass=dev.learning.billingspark.jobs.ReconcileJob

Args (all optional): clean folder, raw folder (for `provider_export/`), reconciliation folder. Use clean data made from
the same generator run. It writes `discrepancies/` and `summary/` to `data/reconciliation/`, with the results
`MATCHED`, `MISSING_AT_PROVIDER`, `MISSING_INTERNAL`, `AMOUNT_MISMATCH` and `STATUS_MISMATCH`.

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

## Kubernetes

The cluster is [kind](https://kind.sigs.k8s.io/) on a private Linux server, called `ast-lab` in the scripts. Host names,
ports and tool paths are those of this lab: change them for another environment.

    kubectl apply -f k8s/spark-rbac.yaml -f k8s/billing-data-pvc.yaml -f k8s/history-server.yaml
    k8s/build-image.sh 0.9
    k8s/submit.sh clean-invoices dev.learning.billingspark.jobs.CleanInvoicesJob -- /data/raw /data/clean /data/rejected 2026-12-22

`build-image.sh` builds the job image and loads it into kind. `submit.sh` runs `spark-submit` in cluster mode, with the
shared volume mounted at `/data`. The History Server shows the Spark UI of finished jobs. The `.run/` folder has the same
steps as IntelliJ run configurations.

## Airflow

The DAG [billing_pipeline](../airflow/dags/billing_pipeline_dag.py) runs the batch jobs. Each task is a
pod that runs `spark-submit` in cluster mode. The run date is the "as of" date of the data.

    k8s/install-airflow.sh
    kubectl apply -f k8s/airflow-rbac.yaml

The DAGs are baked into the image `billing-airflow` ([airflow/Dockerfile](../airflow/Dockerfile)), and its tag is set in
[k8s/airflow-values.yaml](../k8s/airflow-values.yaml). The other DAGs in the folder are small experiments.

## Streaming

`PaymentEventProducer` sends JSON payment events to the Kafka topic `billing.payment.v1`, some of them late on purpose.
`PaymentsStreamJob` groups them into 1-minute windows per currency, with a 2-minute watermark, and upserts the finished
windows into Postgres ([table](../sql/lab_payments_per_minute.sql)). Offsets and open windows are kept in a checkpoint, so
a restart goes on where it stopped. Kafka and Postgres run on the server outside kind. The database user and password
come from the Kubernetes Secret `billing-postgres`. Run configurations: `PaymentEventProducer on kind`,
`PaymentsStreamJob on kind` and `Stop PaymentsStreamJob on kind`.
