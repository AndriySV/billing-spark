# Spark Learning Project

Learning project: Apache Spark with Java 21 and Maven. The full background, goals, rules, and plan are in the imported file below. Read it and follow it.

@docs/PLAN.md

## Quick rules
- I am new to Spark: explain Spark-specific things briefly, using simple English.
- Work step by step. Propose first, wait for my OK.
- Never guess versions or APIs. Check official docs.
- Keep the "Current status" section in `docs/PLAN.md` up to date after each step.
- Build command: `mvn -s /Users/asvyryd/IdeaProjects/settings.xml clean verify`
- After each implementation step, run the `simplify` skill on the changed code, then rebuild.

## Commands
Use JDK 21: `export JAVA_HOME=$(/usr/libexec/java_home -v 21)` (the default `java` on this machine is 25).
- Maven settings file: `/Users/asvyryd/IdeaProjects/settings.xml` (outside this repo). Pass it with `-s` on every `mvn` command below, e.g. `mvn -s /Users/asvyryd/IdeaProjects/settings.xml clean verify`.
- Build and test: `mvn clean verify`
- Run smoke job: `mvn compile exec:exec` (default job; other jobs: `-Dexec.mainClass=<class>`, main args: `-Djob.args="a b c"`)
- Generate raw data: `mvn compile exec:exec -Dexec.mainClass=dev.learning.billingspark.jobs.GenerateDataJob -Djob.args="data/raw 1000000 42 2026-12-22"`
- Clean data: `mvn compile exec:exec -Dexec.mainClass=dev.learning.billingspark.jobs.CleanInvoicesJob -Djob.args="data/raw data/clean data/rejected 2026-12-22"` (use the same asOfDate as the generator)
- Monthly report: `mvn compile exec:exec -Dexec.mainClass=dev.learning.billingspark.jobs.MonthlyRevenueJob` (args: `[cleanDir] [rawDir] [reportsDir]`)
- Reconcile: `mvn compile exec:exec -Dexec.mainClass=dev.learning.billingspark.jobs.ReconcileJob` (args: `[cleanDir] [rawDir] [reconDir=data/reconciliation]`; needs clean data from the same generator run)
- Cluster build (Spark not in jar): `mvn clean package -Dspark.scope=provided`
- Job image for kind: `k8s/build-image.sh [tag]` (builds the jar, builds the image on Docker context `ast-lab`, then `ssh ast-lab kind load docker-image`; the kind CLI is on the server, not the Mac). Pods must use `imagePullPolicy: IfNotPresent`: kind has no registry.
- spark-submit (Mac): on `PATH` via `~/.zshrc` (`SPARK_HOME=~/tools/spark-4.2.1-bin-hadoop3`, official Spark 4.2.1 download, outside the repo; needs JDK 21 in `JAVA_HOME`). `SPARK_HOME` wins over the path of the script you call, so `k8s/submit.sh` sets it itself.
- Spark is 4.2.1 on purpose, not 4.3.0: the BigQuery connector has no 4.3 build. Move up when `spark-4.3-bigquery` exists.
- Run a job on kind: `k8s/submit.sh <name> <main class> [--conf ...] [-- job args]`, paths under `/data` (PVC `billing-data`, `k8s/billing-data-pvc.yaml`) (spark-submit in cluster mode; image tag from `IMAGE_TAG`, default in the script; driver pod is `<name>-driver`). Output: `kubectl logs -n spark <name>-driver`. IntelliJ Shell Script configs must run a script file: the inline "Script text" field is one line only.
- Never hard-code `.master(...)` in jobs: a master set in code wins over spark-submit. Use `SparkSessionFactory.create`.
- Spark UI of finished jobs: History Server `k8s/history-server.yaml` (always running, reads `/data/spark-events`, written by every job through `k8s/submit.sh`). (Re)deploy with IntelliJ config `Spark History Server on kind` (`kubectl apply`, safe to repeat). Open with IntelliJ config `Spark History UI` (port-forward), then http://localhost:18080.
- Airflow (batch orchestration, namespace `airflow`): install or upgrade with `k8s/install-airflow.sh` (IntelliJ `Airflow on kind`; settings in `k8s/airflow-values.yaml`). UI: IntelliJ `Airflow UI` → http://localhost:18088 (admin / admin). Needs Helm >= 3.19: the script uses `~/tools/helm-v3.22.2` (the `helm` on PATH is older). Secrets `airflow-api-secret`, `airflow-jwt`, `airflow-fernet` are created once by the script, never in git. Do not add `--wait` to `helm upgrade`: the migration job runs after the install and the pods wait for it. Task logs are lost when the scheduler pod restarts (no log volume).
- DAGs live in `airflow/dags/`, baked into image `billing-airflow` (`airflow/Dockerfile`). To ship a DAG change use a NEW tag: `docker --context ast-lab build -t billing-airflow:<tag> airflow/`, `ssh ast-lab kind load docker-image billing-airflow:<tag> --name kind`, set the tag in `k8s/airflow-values.yaml`, run `k8s/install-airflow.sh`. New DAGs start paused.
- Airflow may start pods in `spark` through `k8s/airflow-rbac.yaml` (`kubectl apply -f`); no `pods/exec` on purpose. Check rights with `kubectl auth can-i create pods --subresource=exec ...`: the form `pods/exec` means resource/name and gives a misleading `yes`.
- Batch pipeline in Airflow: DAG `billing_pipeline` (trigger in the UI). Each task is a launcher pod (ServiceAccount `spark-driver`) running `spark-submit` in cluster mode; its `--conf` list in `airflow/dags/billing_pipeline_dag.py` repeats `k8s/submit.sh` (change both), and `SPARK_IMAGE` there is the job image tag. Submitting from inside the cluster needs `patch` on services/configmaps and `get`/`create`/`patch` on networkpolicies (`k8s/spark-rbac.yaml`); from the Mac the admin kubeconfig hides this. Not verified: whether a failed driver turns the task red. Other DAGs (`hello`, `practice`, `pod_test`, `hello_spark`) are learning examples.
- Look at /data: `k8s/data-browser.yaml` (helper pod, sleeps 1 h; IntelliJ config `Data browser on kind` recreates it), then IntelliJ Pod → Open Shell.
- Send payment events: IntelliJ `PaymentEventProducer on kind` (args `[bootstrap] [topic] [eventsPerSecond] [durationSeconds, 0 = forever] [seed]`). Check: `docker --context ast-lab exec kafka-broker-1 kafka-get-offsets --bootstrap-server broker1:9092 --topic billing.payment.v1`.
- Streaming job: IntelliJ `PaymentsStreamJob on kind` (always running; `waitAppCompletion=false`, so spark-submit returns at once; DB user/password from Secret `billing-postgres` as env `PG_USER`/`PG_PASSWORD` via `spark.kubernetes.driver.secretKeyRef.*`), stop with `Stop PaymentsStreamJob on kind` (deletes the driver pod; executors go with it). Starting again resumes from `/data/checkpoints/payments`; delete that folder to start fresh (needed after changing the query's state, e.g. window or groupBy). Append mode: the last windows are written only when newer events move the watermark. Check results: `docker --context ast-lab exec postgres-postgres-1 psql -U <db user> -d play_db -c "SELECT * FROM lab.payments_per_minute ORDER BY window_start"`.
- Fat jar: spark-sql-kafka-0-10 excludes Hadoop/Scala/spark-tags/snappy/jsr305 (it lists them as compile, which upgrades them from provided: jar went 9 MB -> 68 MB). kafka-clients excludes zstd/lz4/snappy (Spark has them; lz4 is relocated to `at.yawk.lz4`). slf4j-api is declared directly with `${spark.scope}`: kafka-clients' runtime-scoped slf4j 1.7 would otherwise win Maven's nearest-wins and break the cluster build.
- BigQuery connector `spark-4.2-bigquery` is self-contained: keep the `*:*` exclusion in `pom.xml` (without it the cluster jar goes from 52 MB to 114 MB with duplicate Netty/Arrow/Jackson/Protobuf).
- Phase 4 infra on ast-lab (Docker, OUTSIDE kind): Kafka brokers `ast-lab:39092/39094/39096` (plaintext, auto-create OFF, create topics with `docker --context ast-lab exec kafka-broker-1 kafka-topics --bootstrap-server broker1:9092 ...`), Postgres 16 `ast-lab:5432` db `play_db` schema `lab`. Pods reach them via `k8s/pod-template.yaml` (hostAliases ast-lab -> 172.24.0.1 = gateway of the Docker network `kind`). DB credentials only in K8s Secret `billing-postgres` (keys username, password): never in git.
- Cluster objects: `k8s/spark-rbac.yaml` (namespace `spark`, ServiceAccount `spark-driver`). kubectl needs the SSH tunnel running.
- `--add-opens` flags live in the file `spark-jvm.args` (Java @argfile, used by Surefire and `exec:exec`).
- All jobs run in a separate JVM via `exec:exec`, not `exec:java`: `--add-opens` cannot be set inside Maven's own JVM, and the plugin config (`commandlineArgs`) is shared by both goals, so `exec:java` is not supported.
- `exec:exec` prints the job's output through Maven's log, so `mvn -q` hides it.
- Spark UI: add `-Dspark.ui.wait=120` (cluster: `--conf spark.ui.wait=30`, also keeps the executor pods alive; IntelliJ config `HelloSparkJob on kind`) to keep a finished job alive (handled in `SparkSessionFactory.stop`; the pom passes it to the job JVM). Jobs must call `SparkSessionFactory.stop(spark)`, not `spark.stop()`.
- Plan: add `-Dspark.job.explain=true` to print each job's main plan (`PlanExplainer.explainIfEnabled`, called before writes / before `cache()`).

- BigQuery: project `fin-events-lab`, dataset `billing_dw` (EU). DDL in `sql/bigquery/`, setup commands in `gcp/setup.md`. `LoadToBigQueryJob` needs the Secret `gcp-bq-sa` (ns `spark`) on the cluster; DAG param `rows` defaults to 10000. Never touch datasets `app_logs` and `fin_events` there.

## Layout
Base package `dev.learning.billingspark`: `common` (SparkSessionFactory, ReferenceReader, PlanExplainer, LabEndpoints), `generator` (plain Java, no Spark: InvoiceGenerator, RawInvoice, Defect, ProviderExportGenerator, ProviderRecord, Discrepancy, PaymentEventGenerator, PaymentEvent), `jobs` (HelloSparkJob, GenerateDataJob, CleanInvoicesJob, MonthlyRevenueJob, ReconcileJob, PaymentEventProducer, PaymentsStreamJob, LoadToBigQueryJob), `model` (InvoiceSchemas, ReferenceData, RejectReason, ReconResult: shared by all jobs).
- `Defect` names match `RejectReason` names on purpose: the end-to-end test compares the counts one by one.
- `Discrepancy` names will match ReconcileJob's results the same way. The provider export is made only from `Defect.NONE` invoices (= exactly the rows in clean/).

## Spark gotchas seen here
- Spark 4 runs in ANSI mode by default: `cast` / `to_date` on bad input throw. Use `Column.try_cast` / `functions.try_to_date` for raw data.
