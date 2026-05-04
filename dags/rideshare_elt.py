from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

# 1. Define the rules of the pipeline
default_args = {
    'owner': 'data_engineer',
    'retries': 1,
    'retry_delay': timedelta(minutes=2), # If a task fails, wait 2 mins and try again
}

# The path to your credentials inside the Linux container
KEY_PATH = "/opt/airflow/dags/rideshare-pipeline-proj-e4b532f26eb6.json"

with DAG(
    'rideshare_elt_pipeline',
    default_args=default_args,
    schedule_interval='@daily', # Run at midnight every night
    start_date=datetime(2026, 4, 29),
    catchup=False,
    tags=['rideshare', 'elt']
) as dag:

    # Task 1: Ingest JSON API to Google Cloud Storage
    ingest_task = BashOperator(
        task_id='extract_and_load_api',
        bash_command=f'export GOOGLE_APPLICATION_CREDENTIALS={KEY_PATH} && python /opt/airflow/dags/scripts/ingest_to_gcs.py'
    )

    # Task 2: Process with PySpark (No winutils.exe needed because we are in Linux!)
    spark_task = BashOperator(
        task_id='transform_with_spark',
        bash_command=f'export GOOGLE_APPLICATION_CREDENTIALS={KEY_PATH} && python /opt/airflow/dags/scripts/process_with_spark.py'
    )

    # Task 3: Run dbt models and tests
    # We use --profiles-dir . to tell dbt to look for the profiles.yml file in the current folder
    dbt_task = BashOperator(
        task_id='dbt_build_and_test',
        bash_command=f'export GOOGLE_APPLICATION_CREDENTIALS={KEY_PATH} && cd /opt/airflow/dags/rideshare_dbt && dbt run --profiles-dir . && dbt test --profiles-dir .'
    )

    # 4. Set the Dependencies (The execution order)
    ingest_task >> spark_task >> dbt_task