"""Example DAG demonstrating LatestOnlyOperator with a trigger for AF3 (Airflow 3.x).

The LatestOnlyOperator skips downstream tasks unless the current DAG run is the most recent.
"""

from __future__ import annotations

import pendulum

from airflow.sdk import DAG
from airflow.providers.standard.operators.latest_only import LatestOnlyOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator

with DAG(
    dag_id="latest_only_with_trigger",
    schedule="@hourly",
    start_date=pendulum.datetime(2021, 1, 1, tz="UTC"),
    catchup=False,
    tags=["core"],
) as dag:
    latest_only = LatestOnlyOperator(task_id="latest_only")

    task1 = BashOperator(
        task_id="task1",
        bash_command="echo 'Runs on every DAG run'",
    )

    task2 = BashOperator(
        task_id="task2",
        bash_command="echo 'Runs only on the latest DAG run'",
    )

    task3 = EmptyOperator(task_id="task3")

    task1 >> latest_only >> task2 >> task3
