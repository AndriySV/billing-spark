from airflow.sdk import DAG
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator

SPARK_IMAGE = "billing-spark:0.7"

with DAG(dag_id="hello_spark", schedule=None):

    # The pod is only the launcher: spark-submit in it creates the driver pod and waits for it.
    KubernetesPodOperator(
        task_id="hello_spark_job",
        name="launch-hello-spark",
        namespace="spark",
        service_account_name="spark-driver",  # spark-submit needs the right to create the driver pod
        image=SPARK_IMAGE,
        image_pull_policy="IfNotPresent",
        cmds=["/opt/spark/bin/spark-submit"],
        arguments=[
            "--master", "k8s://https://kubernetes.default.svc",
            "--deploy-mode", "cluster",
            "--name", "hello-spark",
            "--class", "dev.learning.billingspark.jobs.HelloSparkJob",
            "--conf", "spark.kubernetes.namespace=spark",
            "--conf", "spark.kubernetes.authenticate.driver.serviceAccountName=spark-driver",
            "--conf", f"spark.kubernetes.container.image={SPARK_IMAGE}",
            "--conf", "spark.kubernetes.container.image.pullPolicy=IfNotPresent",
            "--conf", "spark.executor.instances=2",
            # Same volume and event log as k8s/submit.sh, so the History Server shows this run.
            "--conf", "spark.kubernetes.driver.volumes.persistentVolumeClaim.data.options.claimName=billing-data",
            "--conf", "spark.kubernetes.driver.volumes.persistentVolumeClaim.data.mount.path=/data",
            "--conf", "spark.kubernetes.executor.volumes.persistentVolumeClaim.data.options.claimName=billing-data",
            "--conf", "spark.kubernetes.executor.volumes.persistentVolumeClaim.data.mount.path=/data",
            "--conf", "spark.eventLog.enabled=true",
            "--conf", "spark.eventLog.dir=file:/data/spark-events",
            "local:///opt/spark/app/billing-spark.jar",
        ],
        in_cluster=True,
        get_logs=True,
    )
