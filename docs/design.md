# Design notes

## BigQuery

The pipeline output is also loaded into BigQuery (dataset `billing_dw`, location `EU`). Setup and run commands:
[gcp/setup.md](../gcp/setup.md). Table definitions: [sql/bigquery/](../sql/bigquery/).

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

## Lab shortcuts and known limitations

- Airflow uses the default `admin` / `admin` login and is reached only through a port-forward. Kafka is plaintext on a
  private network. Production needs real authentication and TLS.
- Airflow uses `LocalExecutor` and the chart's own Postgres, and task logs are not kept across restarts.
- It is not yet tested that a failed Spark driver turns the Airflow task red.
- When two valid rows share an `invoice_id` but differ, which one is kept is not defined. The generator only makes
  identical copies. A real feed needs a tie-breaker such as a version or an update time.
- The BigQuery comparison query is run by hand.
