from datetime import datetime, timedelta

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

with DAG(dag_id="practice", schedule="*/2 * * * *",
         start_date=datetime(2026, 12, 1), catchup=False):

    prepare = BashOperator(task_id="prepare", bash_command="echo run date {{ ds }}, run time {{ ts }}")
    check = BashOperator(
        task_id="check",
        bash_command="test '{{ var.value.get('practice_ok', 'no') }}' = yes",
        retries=2,
        retry_delay=timedelta(seconds=30),
    )
    finish = BashOperator(task_id="finish", bash_command="echo done")

    prepare >> check >> finish
