from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta, timezone
import sys

sys.path.insert(0, "/opt/airflow")
from script import store_metrics

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=2)
}

with DAG(
    dag_id="test_store_metrics",
    default_args=default_args,
    description="Test store_metrics function and database connection",
    schedule=None,  # Manual trigger only
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["test", "metrics"],
) as dag:

    test_metrics_task = PythonOperator(
        task_id="test_store_metrics",
        python_callable=store_metrics,
    )

    test_metrics_task