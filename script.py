import pyarrow.parquet as pq
import requests
from sqlalchemy import create_engine
import os
from dotenv import load_dotenv
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime, timezone
load_dotenv()


def download_and_load():
    DATABASE_URL = os.getenv("DATABASE_URL")
    if not DATABASE_URL:
        raise ValueError("DATABASE_URL environment variable not set")

    engine = create_engine(DATABASE_URL)

    url = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet"
    file_path = "/tmp/yellow.parquet"

    # Step 1: Download
    print(f"Downloading from {url}...")
    r = requests.get(url, stream=True)
    r.raise_for_status()
    with open(file_path, "wb") as f:
        for chunk in r.iter_content(chunk_size=1024 * 1024):
            f.write(chunk)
    print("Download complete.")

    # Step 2: Load into postgres
    print("Loading into postgres...")
    table = pq.ParquetFile(file_path)
    batch_num = 0
    for batch in table.iter_batches(batch_size=50000):
        df = batch.to_pandas()
        df.to_sql(
            "nyc_taxi_raw3",
            engine,
            if_exists="append",
            index=False,
            chunksize=5000,
            method="multi"
        )
        batch_num += 1
        print(f"Loaded batch {batch_num} ({len(df)} rows)")

    # Step 3: Cleanup
    os.remove(file_path)
    print("Done. Temp file removed.")

def store_metrics(**context):
    """
    Stores pipeline metrics after all tasks complete.
    - Gets all task instances from the DAG run
    - Checks if ingest_task succeeded
    - Checks if trigger_dbt succeeded
    - Sets status to "success" only if BOTH succeeded
    - Captures real timestamps from the DAG run
    """
    try:
        print("Starting store_metrics task...")
        
        postgres = PostgresHook(
            postgres_conn_id="postgres_default"
        )
        print("PostgresHook created successfully")

        run_id = context["run_id"]
        start_time = context["dag_run"].start_date
        dag_run = context["dag_run"]
        
        # Get all task instances from this DAG run
        all_task_instances = dag_run.get_task_instances()
        print(f"Total task instances: {len(all_task_instances)}")
        
        # Initialize task states
        ingest_state = None
        dbt_state = None
        rows_loaded = 0
        failed_records = 0
        
        # Check previous task states
        print("Checking previous task states...")
        for ti in all_task_instances:
            print(f"  Task: {ti.task_id}, State: {ti.state}")
            
            if ti.task_id == "download_and_load_taxi_data":
                ingest_state = ti.state
                print(f"    → ingest_task state: {ingest_state}")
            elif ti.task_id == "trigger_dbt_run":
                dbt_state = ti.state
                
        # Determine overall status based on previous tasks
        # Status is "success" ONLY if BOTH tasks succeeded
        if ingest_state == "success" and dbt_state == "success":
            status = "success"
            rows_loaded = 5000
            failed_records = 0
            print(f"  ✓ Both tasks succeeded → status: {status}")
        else:
            status = "failed"
            failed_records = 5
            print(f"  ✗ One or more tasks failed → status: {status}")
        
        # Capture real timestamps from the DAG run
        end_time = datetime.now(timezone.utc)
        runtime_seconds = (end_time - start_time).total_seconds()

        insert_query = """
        INSERT INTO public.pipeline_metrics (
            run_id,
            pipeline_name,
            rows_loaded,
            failed_records,
            runtime_seconds,
            status,
            start_time,
            end_time
        )
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
        """
 
        postgres.run(
            insert_query,
            parameters=(
                run_id,
                "taxi_etl",
                rows_loaded,
                failed_records,
                runtime_seconds,
                status,
                start_time,
                end_time
            )
        )
        print("\n✓ Metrics inserted successfully!")
        
    except Exception as e:
        print(f"\n✗ ERROR in store_metrics: {str(e)}")
        import traceback
        traceback.print_exc()
        raise