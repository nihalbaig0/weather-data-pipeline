from airflow import DAG 
from airflow.operators.python import PythonOperator
from datetime import timedelta, datetime
import sys
import os

# Make the mounted `api-request/` directory importable inside the container.
# docker-compose mounts it at `/opt/airflow/api-request`.
sys.path.append('/opt/airflow/api-request')
from insert_record import main


def example_task():
    print("Hello, World!")

default_args = {
    'description': 'Orchestrator for weather API',
    'start_date': datetime(2026, 3, 18),
    'catchup': False,
}

dag = DAG(
    dag_id='weather-api-orchestrator',
    default_args=default_args,
    # Free Weatherstack plans are tightly rate-limited.
    schedule=timedelta(minutes=30),
)

with dag:
    task_1 = PythonOperator(
        task_id='ingest_data_task',
        python_callable=main,
    )
