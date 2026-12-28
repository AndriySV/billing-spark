-- The load job may change tables in this dataset only.
GRANT `roles/bigquery.dataEditor` ON SCHEMA billing_dw
TO "serviceAccount:billing-bq-loader@fin-events-lab.iam.gserviceaccount.com";
