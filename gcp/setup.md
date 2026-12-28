# GCP setup for the BigQuery warehouse

Project `fin-events-lab`, dataset `billing_dw` (location `EU`). The project also holds the datasets
`app_logs` and `fin_events`, which do not belong to this pipeline: do not change them, and do not delete the project.

Billing must be enabled (the BigQuery sandbox has no DML). The billing account has a budget of 10 USD per month;
a budget sends alerts and does not stop spending.

Run from the repository root. All steps were applied on 2026-12-28.

## APIs

    gcloud services enable bigquery.googleapis.com bigquerystorage.googleapis.com \
      iam.googleapis.com iamcredentials.googleapis.com --project=fin-events-lab

## Dataset and tables

Safe to run again (`IF NOT EXISTS`). A change to an existing table needs `ALTER TABLE`.

    bq query --project_id=fin-events-lab --location=EU --use_legacy_sql=false < sql/bigquery/01_schema.sql

## Service account of the load job

`bigquery.jobUser` on the project (run jobs), `bigquery.dataEditor` on `billing_dw` only.

    gcloud iam service-accounts create billing-bq-loader \
      --display-name="Billing BigQuery loader" --project=fin-events-lab

    gcloud projects add-iam-policy-binding fin-events-lab \
      --member=serviceAccount:billing-bq-loader@fin-events-lab.iam.gserviceaccount.com \
      --role=roles/bigquery.jobUser --condition=None

    bq query --project_id=fin-events-lab --location=EU --use_legacy_sql=false < sql/bigquery/02_grants.sql

No key is created here.
