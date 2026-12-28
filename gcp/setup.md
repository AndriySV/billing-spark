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

## Key for the cluster

Pods on kind use a JSON key, stored only in the Secret `gcp-bq-sa`. The key does not expire: delete it when the setup is removed.

    gcloud iam service-accounts keys create ~/.gcp/billing-bq-loader-key.json \
      --iam-account=billing-bq-loader@fin-events-lab.iam.gserviceaccount.com
    kubectl create secret generic gcp-bq-sa -n spark --from-file=key.json=$HOME/.gcp/billing-bq-loader-key.json
    rm ~/.gcp/billing-bq-loader-key.json

## Running the load job from the Mac (impersonation, no key)

Once: allow your account to create tokens for the service account (takes a few minutes to apply).

    gcloud iam service-accounts add-iam-policy-binding billing-bq-loader@fin-events-lab.iam.gserviceaccount.com \
      --member=user:<YOUR_ACCOUNT> --role=roles/iam.serviceAccountTokenCreator --project=fin-events-lab

Once: create the impersonation credentials in their own file, so other default credentials stay as they are.

    cd ~/.config/gcloud
    cp -p application_default_credentials.json application_default_credentials.json.keep   # if it exists
    gcloud auth application-default login \
      --impersonate-service-account=billing-bq-loader@fin-events-lab.iam.gserviceaccount.com
    mv application_default_credentials.json billing-bq-adc.json
    mv application_default_credentials.json.keep application_default_credentials.json

Run (from the repository root, after building the jar with `-Dspark.scope=provided`):

    export GOOGLE_APPLICATION_CREDENTIALS=$HOME/.config/gcloud/billing-bq-adc.json
    export SPARK_HOME=$HOME/tools/spark-4.2.1-bin-hadoop3 SPARK_LOCAL_IP=127.0.0.1
    $SPARK_HOME/bin/spark-submit --master 'local[*]' --conf spark.driver.host=127.0.0.1 \
      --class dev.learning.billingspark.jobs.LoadToBigQueryJob target/billing-spark-1.0-SNAPSHOT-fat.jar

`SPARK_LOCAL_IP` and `spark.driver.host`: on this Mac, Spark's jar download over the network address fails.
