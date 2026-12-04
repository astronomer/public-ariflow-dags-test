"""Example DAG demonstrating various sensors for AF3 (Airflow 3.x)."""

from __future__ import annotations

from datetime import timedelta

import pendulum

from airflow.sdk import DAG
from airflow.providers.standard.sensors.bash import BashSensor
from airflow.providers.standard.sensors.time_delta import TimeDeltaSensor
from airflow.operators.empty import EmptyOperator

with DAG(
    dag_id="example_sensors",
    schedule=None,
    start_date=pendulum.datetime(2021, 1, 1, tz="UTC"),
    catchup=False,
    tags=["core"],
) as dag:
    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    bash_sensor = BashSensor(
        task_id="bash_sensor",
        bash_command="echo 'sensor check passed'",
    )

    time_sensor = TimeDeltaSensor(
        task_id="time_delta_sensor",
        delta=timedelta(seconds=1),
    )

    start >> [bash_sensor, time_sensor] >> end
