from airflow.sdk import DAG
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator

with DAG(dag_id="pod_test", schedule=None):

    KubernetesPodOperator(
        task_id="start_pod",
        name="airflow-pod-test",
        namespace="spark",
        image="billing-spark:0.6",
        image_pull_policy="IfNotPresent",
        cmds=["echo"],
        arguments=["Hello from a pod in spark"],
        in_cluster=True,
        get_logs=True,
    )
