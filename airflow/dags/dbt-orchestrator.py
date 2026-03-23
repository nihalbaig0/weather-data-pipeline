"""
DAG: ingest raw weather data, then run dbt models in a one-off container.

Requires on the Airflow container:
  - /var/run/docker.sock mounted
  - apache-airflow-providers-docker installed
  - WEATHER_PROJECT_HOST_ROOT = absolute path on the *Docker host* to this repo
    (bind-mount sources are resolved on the host, not inside the Airflow container).
"""
import os
import sys

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.docker.operators.docker import DockerOperator
from datetime import datetime, timedelta
from docker.types import Mount

# Ingest inside this DAG so dbt always has a source table to transform.
sys.path.append("/opt/airflow/api-request")
from insert_record import main

# Host path to weather-data-project (must match files on the machine running dockerd)
PROJECT_HOST = os.environ.get(
    "WEATHER_PROJECT_HOST_ROOT",
    "/root/nihal_test/airflow/weather-data-project",
)

default_args = {
    "description": "A DAG to orchestrate data",
    "start_date": datetime(2025, 4, 30),
    "catchup": False,
}

dag = DAG(
    dag_id="weather-dbt-orchestrator",
    default_args=default_args,
    # Weatherstack free tiers are tightly rate-limited.
    schedule=timedelta(minutes=5),
)

with dag:
    task_ingest = PythonOperator(
        task_id="ingest_data_task",
        python_callable=main,
    )

    task_transform = DockerOperator(
        task_id="transform_data_task",
        image="ghcr.io/dbt-labs/dbt-postgres:1.9.latest",
        # Full refresh avoids stale __dbt_backup / half-renamed table state after failed runs
        command=["run", "--full-refresh"],
        working_dir="/usr/app",
        mounts=[
            Mount(
                type="bind",
                source=f"{PROJECT_HOST}/dbt/my_project",
                target="/usr/app",
            ),
            Mount(
                type="bind",
                source=f"{PROJECT_HOST}/dbt/profiles.yml",
                target="/root/.dbt/profiles.yml",
            ),
        ],
        network_mode=os.environ.get(
            "DOCKER_NETWORK",
            "weather-data-project_my_network",
        ),
        docker_url="unix:///var/run/docker.sock",
        auto_remove="success",
        mount_tmp_dir=False,
    )

    task_ingest >> task_transform
