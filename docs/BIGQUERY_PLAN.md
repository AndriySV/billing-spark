# Phase 6 plan: load the billing data into BigQuery

Status: Phase 1 done (2026-12-28), Phase 2 is next. Written 2026-12-27. We execute it one phase at a time,
with the same rule as before: explain, show the command, wait for OK, run, explain the result.

## 0. Decisions and checked facts

### Compatibility check

| Question | Result |
|---|---|
| Connector for Spark 4.3.0? | **No.** There is no `spark-4.3-bigquery`. Newest is `spark-4.2-bigquery` 0.46.2. |
| Java 21? | The connector requires Java 17 or newer. Java 21 is not named explicitly; Phase 2 tests it. |
| Decision (2026-12-28) | **The whole project moves from Spark 4.3.0 to 4.2.1**, with `spark-4.2-bigquery` 0.46.2. |

Nothing in the project needs 4.3, and one Spark version is simpler than two builds, images and `spark-submit` versions.
Spark 4.2.1 uses the same Scala, Kafka, SLF4J, Log4j and Hadoop versions and the same `--add-opens` options as 4.3.0.
Move back up when a 4.3 connector exists.

Other options, not chosen: a separate loader project on 4.2.1 (two Spark versions), the 4.2 connector on 4.3
(unsupported), or no connector (Parquet to GCS, then load jobs through the Java client).

### Other decisions

| Topic | Decision |
|---|---|
| Location | `EU` multi-region for the dataset and the bucket. Cannot be changed later. |
| Code layout | `LoadToBigQueryJob` is one more class in `jobs/`. Same `pom.xml`, jar and image. The code of existing jobs does not change. |
| Table definition | SQL DDL in the repo owns schema, partitioning and clustering. Spark only writes rows. |
| Write method | **Direct** (main path). Indirect is practiced in Phase 6. |
| Idempotency | Full overwrite for the fact table; one-partition overwrite for rejected rows. |
| Auth on kind | Service account JSON key in a Kubernetes Secret. Auth from the Mac: impersonation, no key. |

### Target model (dataset `billing_dw`)

| Table | Kind | Partitioning / clustering | Written by |
|---|---|---|---|
| `invoices` | fact | `PARTITION BY issue_date`, `CLUSTER BY country, currency` | Spark, full overwrite |
| `rejected_invoices` | data quality | `PARTITION BY as_of_date` (90 days expiry), `CLUSTER BY reject_reason` | Spark, overwrite of one day |
| `tax_rates` | dimension | none (5 rows) | Spark, full overwrite |
| `spark_monthly_revenue` | reference for the comparison | none | Spark, full overwrite |
| `v_monthly_revenue` | view | - | SQL |
| `monthly_revenue` | table built from the view | `CLUSTER BY country, currency` | SQL (ELT) |

### Type mapping

| Spark | BigQuery | Note |
|---|---|---|
| `StringType` | `STRING` | |
| `DateType` | `DATE` | Calendar day, no time zone. |
| `DecimalType(18,2)` | `NUMERIC(18,2)` | Exact. Plain `NUMERIC` is (38,9); `BIGNUMERIC` is for more. |
| `DecimalType(5,4)` (tax rate) | `NUMERIC(5,4)` | |
| `LongType` | `INT64` | |
| `TimestampType` | `TIMESTAMP` | An instant in UTC, microseconds. |
| `TimestampNTZType` | `DATETIME` | Wall-clock time without zone (not used here). |
| `DoubleType` | `FLOAT64` | Never for money. |

The connector README documents only BigQuery to Spark. The write direction above must be
confirmed with `INFORMATION_SCHEMA.COLUMNS` in Phase 2.

### Direct vs indirect write

| | Direct (Storage Write API) | Indirect (GCS, then load job) |
|---|---|---|
| Path | executors to BigQuery | executors to GCS files to BigQuery |
| Extra setup | none | bucket, `gcs-connector` jar, Hadoop settings |
| IAM | BigQuery only | BigQuery + bucket |
| Price | 2 TiB/month free, then about $0.025/GiB | load jobs are free |
| Creates partitioned tables | no, the table must exist | yes |
| `datePartition` option | not supported | supported |

**Recommendation: direct.** Fewer parts, less access, and we create tables with DDL anyway.
It is also the connector's newer path, while indirect is its default, so set `writeMethod=direct` explicitly.

Open connector issues to watch (from their GitHub pages, not all confirmed by maintainers):

- [#1607](https://github.com/GoogleCloudDataproc/spark-bigquery-connector/issues/1607): direct write with 0.46.2 fails with `INTERNAL` when requests are near 20 MB (reported on a clustered table, like ours). Mitigation: more, smaller write partitions; else indirect.
- [#1616](https://github.com/GoogleCloudDataproc/spark-bigquery-connector/issues/1616): indirect full overwrite of a partitioned table ended with exit code 0 and no change (reported on connector 0.34.0). Lesson: always check the data, not the exit code.
- [#1514](https://github.com/GoogleCloudDataproc/spark-bigquery-connector/issues/1514): indirect dynamic overwrite fails on the second run if `partitionField`/`partitionType` are passed. Do not pass them for existing tables.

### Idempotency options

| Approach | Good | Bad | Use here |
|---|---|---|---|
| Full overwrite | Simple; result always equals the source | Rewrites everything | `invoices`: every run is a full snapshot |
| Partition overwrite | Cheap for incremental feeds; keeps history | Partitions missing from the input stay (stale data) | `rejected_invoices` |
| Staging table + `MERGE` | Handles late changes to single rows | More code, query cost | interview topic only |
| Append + dedup view | Simple write | Table grows, every reader pays | no |

Why not partition overwrite for `invoices`: the generator builds dates relative to `asOfDate`,
so a new run shifts the date range and old partitions would remain.

---

## Phase 1: GCP foundation (project, dataset, service account)

**Goal:** an empty, secured and cost-protected warehouse.

**Steps**
1. Use the existing project `fin-events-lab` and the logged-in personal account (checked 2026-12-28; billing is on). It already has datasets `app_logs` and `fin_events`: do not touch them.
2. Enable APIs. Billing is required: the BigQuery sandbox has no DML (overwrite needs `MERGE`) and expires tables after 60 days.
3. Budget: already exists ($10 per month for the whole billing account, alerts at 50/90/100/150%). A budget warns, it does not stop spending.
4. Create the dataset and tables from DDL.
5. Create the service account and grant roles.

**Files**
- `sql/bigquery/01_schema.sql` (dataset and `CREATE TABLE` statements with column descriptions)
- `sql/bigquery/02_grants.sql` (dataset grant)
- `gcp/setup.md` (the commands below, with placeholders for project and billing ids)

**GCP resources (described, not run)**
```bash
gcloud services enable bigquery.googleapis.com bigquerystorage.googleapis.com \
  iam.googleapis.com iamcredentials.googleapis.com --project=fin-events-lab
bq --location=EU mk --dataset fin-events-lab:billing_dw
bq query --use_legacy_sql=false < sql/bigquery/01_schema.sql
gcloud iam service-accounts create billing-bq-loader
gcloud projects add-iam-policy-binding fin-events-lab \
  --member=serviceAccount:billing-bq-loader@fin-events-lab.iam.gserviceaccount.com \
  --role=roles/bigquery.jobUser
```
```sql
GRANT `roles/bigquery.dataEditor` ON SCHEMA billing_dw
TO "serviceAccount:billing-bq-loader@fin-events-lab.iam.gserviceaccount.com";
```

Least privilege: `jobUser` can only be granted on the project (run jobs). `dataEditor` is only on this
dataset. No `Editor`, `Owner` or `bigquery.admin`. `readSessionUser` only if a job must read from BigQuery.

**Done when**
- `bq show` displays both partitioned tables with the expected partitioning and clustering.
- The service account has exactly these two roles and no key yet.

**Risks:** wrong gcloud account or project; dataset created in `US` by mistake.

---

## Phase 2: the load job, run from the Mac

**Goal:** `LoadToBigQueryJob` loads local Parquet into BigQuery, and a re-run changes nothing.

**Steps**
1. (Done 2026-12-28) Move the project to Spark 4.2.1: `pom.xml`, `k8s/Dockerfile`, `k8s/history-server.yaml`, `k8s/submit.sh`, a 4.2.1 `spark-submit` in `~/tools`, a new image tag (also in the DAG), docs.
2. (Done 2026-12-28) Prove nothing broke: `mvn clean verify`, then the pipeline on kind. Delete `/data/checkpoints/payments` before starting the streaming job again: a 4.3 checkpoint may not work on 4.2.
3. Add the connector to `pom.xml` and write `LoadToBigQueryJob`. Args: `<mode: clean|report> <cleanDir> <rejectedDir> <rawDir> <reportsDir> <project.dataset> <asOfDate>`.
   - `clean`: `invoices`, `rejected_invoices`, `tax_rates`. `report`: `spark_monthly_revenue`.
   - Explicit Spark schemas. Compare them with the Parquet file schema and fail on a difference (Spark fills a missing Parquet column with null without an error).
   - Pure methods add `as_of_date` and `loaded_at` to rejected rows.
4. Allow impersonation for your user, and log in for local runs.
5. Write `tax_rates` first (smallest), then `invoices`, then `rejected_invoices`.
6. Test idempotency: run twice with the same input, then with another `asOfDate`.
7. For `rejected_invoices`, test `spark.sql.sources.partitionOverwriteMode=DYNAMIC` with direct write. The README does not say it works. Fallback: indirect write with `datePartition` (moves part of Phase 6 here).

**Files**
- `pom.xml`
- `src/main/java/dev/learning/billingspark/jobs/LoadToBigQueryJob.java`, schemas in `model/InvoiceSchemas`
- `src/test/java/dev/learning/billingspark/jobs/LoadToBigQueryJobTest.java` (no calls to GCP)

**GCP commands**
```bash
gcloud iam service-accounts add-iam-policy-binding billing-bq-loader@fin-events-lab.iam.gserviceaccount.com \
  --member=user:<YOU> --role=roles/iam.serviceAccountTokenCreator
gcloud auth application-default login \
  --impersonate-service-account=billing-bq-loader@fin-events-lab.iam.gserviceaccount.com
```

**Done when**
- `mvn clean verify` passes.
- BigQuery row counts equal the Parquet counts.
- A second run gives the same counts and no duplicate `invoice_id`.
- After the overwrite, partitioning, clustering, column types and descriptions are still there.
- A run for another `asOfDate` adds a new rejected partition and keeps the old one.

**Risks**
- Connector fails on a runtime detail (Java 21, impersonated credentials).
- `NUMERIC(18,2)` or column modes rejected on write. Start with `NULLABLE` columns and check nulls with SQL.
- Issue #1607.
- A rejected partition older than 90 days is deleted right after writing (matters for backfills).

---

**Progress (2026-12-28):** `LoadToBigQueryJob` loads `tax_rates` with direct write from the Mac; re-runs keep 5 rows and
the table definition. Found on the way: the connector needs `spark-mllib` on the classpath, and with impersonated
credentials it needs the `credentialsScopes` option. Each direct overwrite is a `MERGE` job (20 MB billed for this table).
`invoices` and `rejected_invoices` load too (checked with 10,000 generated rows: 9,358 + 642; re-runs add nothing;
another `asOfDate` adds its own rejected partition). `mvn clean verify` passes. The DAG has the task `load_to_bigquery`
and a `rows` parameter (default 10,000). It ran green on kind (images 0.8, Secret `gcp-bq-sa`); driver logs and table counts checked.
Still unverified: a failed driver turns the task red.
Open: the report table; a re-run with zero rejected rows probably keeps that day's old rows.

---

## Phase 3: run the job on kind

**Goal:** the same job runs as driver + executor pods, using the key from a Secret.

**Steps**
1. Add key file patterns to `.gitignore` **before** creating the key. Store the key outside the repo.
2. Create the key and the Secret `gcp-bq-sa` in namespace `spark`, then delete the local file.
3. Check that a pod can reach `bigquery.googleapis.com` and `bigquerystorage.googleapis.com`.
4. Build a new `billing-spark` image tag with `k8s/build-image.sh`.
5. Submit with `k8s/submit.sh`, with these extra settings:
```
spark.kubernetes.driver.secrets.gcp-bq-sa=/var/secrets/gcp
spark.kubernetes.executor.secrets.gcp-bq-sa=/var/secrets/gcp
spark.kubernetes.driverEnv.GOOGLE_APPLICATION_CREDENTIALS=/var/secrets/gcp/key.json
spark.executorEnv.GOOGLE_APPLICATION_CREDENTIALS=/var/secrets/gcp/key.json
```

**Files**
- `.gitignore` (`*-key.json`, `gcp-key*.json`, `.gcp/`)
- `.run/LoadToBigQueryJob on kind.run.xml`

**GCP and cluster commands**
```bash
gcloud iam service-accounts keys create ~/.gcp/billing-bq-loader-key.json \
  --iam-account=billing-bq-loader@fin-events-lab.iam.gserviceaccount.com
kubectl create secret generic gcp-bq-sa -n spark --from-file=key.json=$HOME/.gcp/billing-bq-loader-key.json
rm ~/.gcp/billing-bq-loader-key.json
```

**Production approach:** no JSON key. On GKE use Workload Identity Federation: the Kubernetes
ServiceAccount gets a Google identity with short-lived tokens. Outside Google Cloud, use Workload Identity
Federation with the cluster's OIDC issuer. Not used here: our kind cluster has a private OIDC issuer and the
setup (identity pool, provider, uploaded signing keys) would distract from the BigQuery work.

**Done when:** driver ends `Completed`, counts match, `git status` shows no key, and other jobs' pods do not mount the Secret.

**Risks**
- Key creation blocked by the organization policy `iam.disableServiceAccountKeyCreation`.
- Anyone who can create pods in `spark` can mount the Secret. Acceptable for this setup.
- Wrong clock on the server breaks authentication.
- Executors run out of memory while writing.

---

## Phase 4: ELT in BigQuery and verification

**Goal:** monthly revenue built with SQL matches the Spark report exactly.

**Steps**
1. `v_monthly_revenue`: same rules as `MonthlyRevenueJob`: statuses `ISSUED` and `PAID`, join `tax_rates`,
   `ROUND(amount_net * tax_rate, 2)` **per invoice**, then sum by month, country, currency.
   BigQuery `ROUND` and Spark `round` both round halves away from zero for `NUMERIC`/decimal.
2. `CREATE OR REPLACE TABLE monthly_revenue AS SELECT * FROM v_monthly_revenue`.
3. Compare with a full outer join and `ASSERT`.
4. Run the verification queries. Dry-run each one first.

**Which SQL object?** View: always fresh, you pay on every read. Table from SQL: cheap to read, must be
rebuilt. Scheduled query: rebuilds on a timer, but it could run before the load ends; Airflow already knows
the order, so we use Airflow. Materialized view: automatic refresh, but limited SQL.

**Files:** `sql/bigquery/10_monthly_revenue.sql`, `11_compare_revenue.sql`, `12_verify.sql`

**Key queries**
```sql
-- revenue must match
ASSERT (
  SELECT COUNT(*) FROM billing_dw.monthly_revenue b
  FULL OUTER JOIN billing_dw.spark_monthly_revenue s USING (month, country, currency)
  WHERE b.invoice_count IS DISTINCT FROM s.invoice_count
     OR b.amount_net    IS DISTINCT FROM s.amount_net
     OR b.tax_amount    IS DISTINCT FROM s.tax_amount
     OR b.amount_gross  IS DISTINCT FROM s.amount_gross
) = 0 AS 'BigQuery and Spark revenue differ';

-- counts and uniqueness
SELECT COUNT(*), COUNT(DISTINCT invoice_id) FROM billing_dw.invoices;

-- rejected rows by reason (compare with CleanInvoicesJob's log)
SELECT reject_reason, COUNT(*) FROM billing_dw.rejected_invoices
WHERE as_of_date = @as_of_date GROUP BY reject_reason ORDER BY reject_reason;

-- partitions
SELECT partition_id, total_rows FROM billing_dw.INFORMATION_SCHEMA.PARTITIONS
WHERE table_name = 'invoices' ORDER BY partition_id;
```
Partition pruning check: dry-run the same aggregate with and without
`WHERE issue_date BETWEEN DATE '2026-11-01' AND DATE '2026-11-30'` and compare the bytes.

**Cost check before running**
```bash
bq query --use_legacy_sql=false --dry_run 'SELECT ...'
bq query --use_legacy_sql=false --maximum_bytes_billed=200000000 'SELECT ...'
```

**Done when:** the compare `ASSERT` passes, all counts match, and the filtered query estimates far fewer bytes.
Also break one number on purpose and see the `ASSERT` fail.

**Risks:** comparing data from two different runs; a filter that wraps the partition column in a function may not prune.

---

## Phase 5: Airflow

**Goal:** one DAG run loads, transforms and verifies.

```
generate >> clean >> load_bq_clean ----------------------+
                  >> revenue >> load_bq_report ----------+--> bq_transform_verify
                  >> reconcile
```
`load_bq_report` is separate because the report exists only after `revenue`.

**Steps**
1. Give `spark_job` an optional parameter for extra `--conf` values. Existing tasks keep their settings.
2. Add the two load tasks with `{{ ds }}` as `asOfDate`.
3. Add `bq_transform_verify`: a `KubernetesPodOperator` with a small Google Cloud CLI image plus our SQL files.
   It mounts the Secret, activates the service account, and runs the SQL with `--maximum_bytes_billed`.
4. Ship a new Airflow image tag.
5. **Test that a failed Spark driver turns the task red.** This was skipped in step 5.5 and matters now.
   If it stays green, fix that before trusting the DAG.

**Files:** `airflow/dags/billing_pipeline_dag.py`, `k8s/bq-sql.Dockerfile`, `k8s/airflow-values.yaml`

**GCP resources:** none new.

**Done when:** a full run is green, a second run for the same date is green with the same counts, and a forced
failure (wrong dataset name) is red.

**Risks:** hidden green failures; the CLI image is large and slow to load into kind.
No new RBAC is expected; confirm it.

---

## Phase 6 (optional): indirect write

**Goal:** practice the GCS path and compare both methods.

**Steps**
1. Create a staging bucket with a 1-day delete rule, and grant the service account access to this bucket only.
2. Add the `gcs-connector` jar (version checked against Hadoop 3.5.0) and the Hadoop
   settings that the connector README lists for indirect write on self-managed Spark 4.2.
3. Add an option `writeMethod=direct|indirect`. Keep `direct` as default.
4. Run both and compare duration, job history and data.

**GCP commands**
```bash
gcloud services enable storage.googleapis.com
gcloud storage buckets create gs://fin-events-lab-bq-staging --location=EU \
  --uniform-bucket-level-access --public-access-prevention
gcloud storage buckets update gs://fin-events-lab-bq-staging --lifecycle-file=gcp/lifecycle.json
gcloud storage buckets add-iam-policy-binding gs://fin-events-lab-bq-staging \
  --member=serviceAccount:billing-bq-loader@fin-events-lab.iam.gserviceaccount.com \
  --role=roles/storage.objectAdmin
```

**Files:** `pom.xml`, `LoadToBigQueryJob`, `gcp/lifecycle.json`, `gcp/setup.md`

**Done when:** both methods give identical tables, and the bucket is empty after the job.

**Risks:** `gcs-connector` classpath conflicts; issues #1616 and #1514; an extra bucket permission may be needed (add only the exact one from the 403 message).

---

## Phase 7: cost control and experiments

**Goal:** know what each action costs and why.

**Steps and facts** (prices change: check the pricing page)
- On-demand queries: $6.25 per TiB, first 1 TiB per month free. Minimum 10 MB per table and per query.
- Storage: first 10 GiB free. Our data is far below 1 GiB. Batch load jobs are free.
- Set a per-day query quota in the console (a hard limit, unlike a budget).
- Read real cost from `region-eu.INFORMATION_SCHEMA.JOBS_BY_PROJECT` (`total_bytes_billed`), including the connector's `MERGE`. Run it as yourself.
- Expiration: 90 days on `rejected_invoices` partitions. **No** expiration on `invoices`: the data covers 730 days, so old partitions would disappear right after the load.
- Experiment A: daily vs monthly partitions. Daily gives about 730 tiny partitions; BigQuery prefers larger ones. Monthly + clustering is likely the better design for this volume.
- Experiment B: clustering effect. A dry run does not show it; compare billed bytes after running. With well under 1 GiB it may not be visible. Optional: generate 10M rows.
- Experiment C (optional): `require_partition_filter`. It may break the connector's overwrite; test on a copy.

**Files:** `sql/bigquery/20_cost.sql`, `21_experiments.sql`

**Done when:** you can say what one full DAG run costs, and show pruning with numbers.

**Risks:** an experiment left behind keeps storage; `SELECT *` without limits on larger data (`LIMIT` does not reduce bytes billed on an unclustered table).

---

## Phase 8: README and cleanup

**Goal:** notes for interview preparation, and no forgotten resources.

**Steps**
1. README section "BigQuery": architecture, how to run, and short answers on partitioning vs clustering,
   ELT vs ETL (Spark cleans = ETL part; SQL builds revenue = ELT part), idempotency, direct vs indirect,
   types for money, IAM and Workload Identity, cost control, and the limits we met.
2. Update the README's status line (it still says Phase 1), `docs/PLAN.md` and `CLAUDE.md`.
3. Cleanup: delete the service account key, the Secret, the service account and dataset `billing_dw`. **Do not delete the project**: it holds other datasets.

**Commands**
```bash
gcloud iam service-accounts keys list --iam-account=billing-bq-loader@fin-events-lab.iam.gserviceaccount.com
gcloud iam service-accounts keys delete <KEY_ID> --iam-account=billing-bq-loader@fin-events-lab.iam.gserviceaccount.com
kubectl delete secret gcp-bq-sa -n spark
gcloud iam service-accounts delete billing-bq-loader@fin-events-lab.iam.gserviceaccount.com
bq rm -r fin-events-lab:billing_dw
```

**Done when:** you can explain each README point without reading it, and no unused key exists.

**Risks:** removing the wrong dataset; the DAG's BigQuery tasks fail after cleanup.
