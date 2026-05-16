from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

with DAG(
    dag_id="dbt_run",
    start_date=datetime(2024, 1, 1),
    schedule=None,          # only runs when triggered externally
    catchup=False,
) as dag:

    run_dbt = BashOperator(
        task_id="dbt_run",
        bash_command="cd /opt/airflow/dbt && dbt run"
    )