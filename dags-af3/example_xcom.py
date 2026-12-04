"""Example DAG demonstrating the usage of XComs for AF3 (Airflow 3.x)."""

from __future__ import annotations

import pendulum

from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator

value_1 = [1, 2, 3]
value_2 = {"a": "b"}


def push(**kwargs):
    """Pushes an XCom without a specific target."""
    kwargs["ti"].xcom_push(key="value from pusher 1", value=value_1)


def push_by_returning(**kwargs):
    """Pushes an XCom by returning a value."""
    return value_2


def puller(**kwargs):
    """Pulls all previously pushed XComs and verifies values match."""
    ti = kwargs["ti"]

    pulled_value_1 = ti.xcom_pull(key=None, task_ids="push")
    if pulled_value_1 != value_1:
        raise ValueError(f"Values differ: {pulled_value_1} vs {value_1}")

    pulled_value_2 = ti.xcom_pull(task_ids="push_by_returning")
    if pulled_value_2 != value_2:
        raise ValueError(f"Values differ: {pulled_value_2} vs {value_2}")


with DAG(
    dag_id="example_xcom",
    schedule=None,
    start_date=pendulum.datetime(2021, 1, 1, tz="UTC"),
    catchup=False,
    default_args={"owner": "airflow"},
    tags=["core"],
) as dag:
    push1 = PythonOperator(task_id="push", python_callable=push)
    push2 = PythonOperator(
        task_id="push_by_returning", python_callable=push_by_returning
    )
    pull = PythonOperator(task_id="puller", python_callable=puller)

    pull << [push1, push2]
