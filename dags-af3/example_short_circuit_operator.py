"""Example DAG demonstrating ShortCircuitOperator for AF3 (Airflow 3.x)."""

from __future__ import annotations

import pendulum

from airflow.sdk import DAG
from airflow.providers.standard.operators.python import ShortCircuitOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator


def check_condition(condition: bool) -> bool:
    return condition


with DAG(
    dag_id="example_short_circuit_operator",
    schedule=None,
    start_date=pendulum.datetime(2021, 1, 1, tz="UTC"),
    catchup=False,
    tags=["core"],
) as dag:
    start = EmptyOperator(task_id="start")

    # This branch will proceed (condition=True)
    short_circuit_pass = ShortCircuitOperator(
        task_id="short_circuit_pass",
        python_callable=check_condition,
        op_kwargs={"condition": True},
    )

    # This branch will be skipped (condition=False)
    short_circuit_skip = ShortCircuitOperator(
        task_id="short_circuit_skip",
        python_callable=check_condition,
        op_kwargs={"condition": False},
    )

    task_after_pass = BashOperator(
        task_id="task_after_pass",
        bash_command="echo 'This runs because condition was True'",
    )

    task_after_skip = BashOperator(
        task_id="task_after_skip",
        bash_command="echo 'This is skipped because condition was False'",
    )

    end = EmptyOperator(task_id="end", trigger_rule="all_done")

    start >> short_circuit_pass >> task_after_pass >> end
    start >> short_circuit_skip >> task_after_skip >> end
