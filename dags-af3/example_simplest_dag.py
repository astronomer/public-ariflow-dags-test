"""Simplest possible DAG for AF3 (Airflow 3.x)."""

from __future__ import annotations

import pendulum

from airflow.sdk import DAG
from airflow.operators.empty import EmptyOperator

with DAG(
    dag_id="example_simplest_dag",
    schedule=None,
    start_date=pendulum.datetime(2021, 1, 1, tz="UTC"),
    catchup=False,
    tags=["core"],
) as dag:
    EmptyOperator(task_id="task_1") >> EmptyOperator(task_id="task_2")
