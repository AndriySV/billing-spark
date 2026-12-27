from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

with DAG(dag_id="hello", schedule=None):

    say_hello = BashOperator(task_id="say_hello", bash_command="echo Hello from Airflow")
    say_date = BashOperator(task_id="say_date", bash_command="date")

    say_hello >> say_date
