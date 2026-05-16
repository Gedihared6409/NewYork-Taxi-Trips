from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from datetime import datetime, timedelta
import sys

sys.path.insert(0, "/opt/airflow")
from script import download_and_load
from script import store_metrics


default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5)
    
}

with DAG(
    dag_id="nyc_taxi_ingestion",
    default_args=default_args,
    description="Download NYC taxi parquet and load into postgres",
    schedule="@monthly",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["nyc_taxi", "ingestion"],
) as dag:

    ingest_task = PythonOperator(
        task_id="download_and_load_taxi_data",
        python_callable=download_and_load,
    )

    trigger_dbt = TriggerDagRunOperator(
        task_id="trigger_dbt_run",
        trigger_dag_id="dbt_run",   # must match the dag_id in DAG 2
        wait_for_completion=True,   # block until dbt_run finishes
        poke_interval=30,           # check status every 30s
    )
    store_metrics_task = PythonOperator(
        task_id="store_metrics",
        python_callable=store_metrics,
        trigger_rule="all_done"  # Runs after both ingest_task and trigger_dbt
    )

ingest_task >> trigger_dbt >> store_metrics_task