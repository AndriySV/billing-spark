from airflow.sdk import DAG, Param
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator

SPARK_IMAGE = "billing-spark:0.9"
JOBS_PACKAGE = "dev.learning.billingspark.jobs"
BQ_DATASET = "fin-events-lab.billing_dw"

# The service account key for BigQuery: Secret gcp-bq-sa (gcp/setup.md), mounted as a file into the driver
# and the executors. Only the load task gets it.
BQ_KEY_CONFS = [
    "spark.kubernetes.driver.secrets.gcp-bq-sa=/var/secrets/gcp",
    "spark.kubernetes.executor.secrets.gcp-bq-sa=/var/secrets/gcp",
    "spark.kubernetes.driverEnv.GOOGLE_APPLICATION_CREDENTIALS=/var/secrets/gcp/key.json",
    "spark.executorEnv.GOOGLE_APPLICATION_CREDENTIALS=/var/secrets/gcp/key.json",
]


# One task = one Spark application, submitted like k8s/submit.sh does it.
def spark_job(task_id, main_class, job_args, extra_confs=()):
    name = task_id.replace("_", "-")
    confs = [
        "spark.kubernetes.namespace=spark",
        "spark.kubernetes.authenticate.driver.serviceAccountName=spark-driver",
        f"spark.kubernetes.container.image={SPARK_IMAGE}",
        "spark.kubernetes.container.image.pullPolicy=IfNotPresent",
        "spark.executor.instances=2",
        "spark.kubernetes.driver.volumes.persistentVolumeClaim.data.options.claimName=billing-data",
        "spark.kubernetes.driver.volumes.persistentVolumeClaim.data.mount.path=/data",
        "spark.kubernetes.executor.volumes.persistentVolumeClaim.data.options.claimName=billing-data",
        "spark.kubernetes.executor.volumes.persistentVolumeClaim.data.mount.path=/data",
        "spark.eventLog.enabled=true",
        "spark.eventLog.dir=file:/data/spark-events",
        *extra_confs,
    ]
    return KubernetesPodOperator(
        task_id=task_id,
        name=f"launch-{name}",
        namespace="spark",
        service_account_name="spark-driver",
        image=SPARK_IMAGE,
        image_pull_policy="IfNotPresent",
        cmds=["/opt/spark/bin/spark-submit"],
        arguments=[
            "--master", "k8s://https://kubernetes.default.svc",
            "--deploy-mode", "cluster",
            "--name", name,
            "--class", f"{JOBS_PACKAGE}.{main_class}",
            *[part for conf in confs for part in ("--conf", conf)],
            "local:///opt/spark/app/billing-spark.jar",
            *job_args,
        ],
        in_cluster=True,
        get_logs=True,
    )


# max_active_runs=1: all runs read and write the same /data folders.
# rows: number of generated invoices. Small by default to keep the BigQuery load cheap and quick; change it in
# the "Trigger" form for a volume run.
with DAG(dag_id="billing_pipeline", schedule=None, max_active_runs=1,
         params={"rows": Param(10000, type="integer", minimum=1000, maximum=1000000)}):

    # {{ ds }} is the run's date: the same "as of" date for the generator and the cleaner.
    generate = spark_job("generate_data", "GenerateDataJob", ["/data/raw", "{{ params.rows }}", "42", "{{ ds }}"])
    clean = spark_job("clean_invoices", "CleanInvoicesJob",
                      ["/data/raw", "/data/clean", "/data/rejected", "{{ ds }}"])
    revenue = spark_job("monthly_revenue", "MonthlyRevenueJob", ["/data/clean", "/data/raw", "/data/reports"])
    reconcile = spark_job("reconcile", "ReconcileJob", ["/data/clean", "/data/raw", "/data/reconciliation"])

    load = spark_job("load_to_bigquery", "LoadToBigQueryJob",
                     ["clean", "/data/clean", "/data/rejected", "/data/raw", BQ_DATASET, "{{ ds }}"],
                     extra_confs=BQ_KEY_CONFS)

    # Separate task: the report exists only after monthly_revenue.
    load_report = spark_job("load_report_to_bigquery", "LoadToBigQueryJob", ["report", "/data/reports", BQ_DATASET],
                            extra_confs=BQ_KEY_CONFS)

    generate >> clean >> [revenue, reconcile, load]
    revenue >> load_report
