-- The billing warehouse. Location cannot be changed after creation.
CREATE SCHEMA IF NOT EXISTS billing_dw
OPTIONS (
  location = 'EU',
  description = 'Billing warehouse: invoices, data quality and revenue reports'
);

-- Fact table: one row per valid invoice. Loaded by Spark (full overwrite).
CREATE TABLE IF NOT EXISTS billing_dw.invoices (
  invoice_id  STRING        OPTIONS (description = 'Unique invoice id'),
  customer_id STRING        OPTIONS (description = 'Customer id'),
  country     STRING        OPTIONS (description = 'Country code, for example DE'),
  currency    STRING        OPTIONS (description = 'Currency code, for example EUR'),
  issue_date  DATE          OPTIONS (description = 'Invoice date, partition column'),
  amount_net  NUMERIC(18,2) OPTIONS (description = 'Amount without tax'),
  status      STRING        OPTIONS (description = 'ISSUED, PAID or CANCELLED')
)
PARTITION BY issue_date
CLUSTER BY country, currency
OPTIONS (description = 'Clean invoices from the Spark pipeline');

-- Data quality: rows refused by the cleaning job, as original text. Each load replaces one as_of_date.
CREATE TABLE IF NOT EXISTS billing_dw.rejected_invoices (
  invoice_id    STRING    OPTIONS (description = 'Original value'),
  customer_id   STRING    OPTIONS (description = 'Original value'),
  country       STRING    OPTIONS (description = 'Original value'),
  currency      STRING    OPTIONS (description = 'Original value'),
  issue_date    STRING    OPTIONS (description = 'Original text, may not be a date'),
  amount_net    STRING    OPTIONS (description = 'Original text, may not be a number'),
  status        STRING    OPTIONS (description = 'Original value'),
  reject_reason STRING    OPTIONS (description = 'First rule that failed'),
  as_of_date    DATE      OPTIONS (description = 'Run date of the pipeline, partition column'),
  loaded_at     TIMESTAMP OPTIONS (description = 'When the row was loaded')
)
PARTITION BY as_of_date
CLUSTER BY reject_reason
OPTIONS (
  description = 'Rejected invoice rows with the reason',
  partition_expiration_days = 90
);

-- Dimension: tax rate per country. Loaded by Spark (full overwrite).
CREATE TABLE IF NOT EXISTS billing_dw.tax_rates (
  country  STRING       OPTIONS (description = 'Country code'),
  tax_rate NUMERIC(5,4) OPTIONS (description = 'Tax rate as a fraction, 0.1900 = 19%')
)
OPTIONS (description = 'Tax rate per country');

-- Revenue report as computed by Spark, used to check the revenue computed in BigQuery.
CREATE TABLE IF NOT EXISTS billing_dw.spark_monthly_revenue (
  month         STRING        OPTIONS (description = 'yyyy-MM'),
  country       STRING        OPTIONS (description = 'Country code'),
  currency      STRING        OPTIONS (description = 'Currency code'),
  invoice_count INT64         OPTIONS (description = 'Number of invoices'),
  amount_net    NUMERIC(18,2) OPTIONS (description = 'Sum without tax'),
  tax_amount    NUMERIC(18,2) OPTIONS (description = 'Sum of tax'),
  amount_gross  NUMERIC(18,2) OPTIONS (description = 'Sum with tax')
)
OPTIONS (description = 'Monthly revenue report from the Spark pipeline');
