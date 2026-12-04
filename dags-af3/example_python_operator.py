"""Example DAG demonstrating PythonOperator for AF3 (Airflow 3.x)."""

from __future__ import annotations

import pendulum

from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator


def print_context(**context):
    """Print the Airflow context."""
    print(f"run_id={context['run_id']}")
    print(f"logical_date={context.get('logical_date')}")
    return "Done"


def my_sleeping_function(random_base: float):
    """Simulates workload by sleeping."""
    import time

    time.sleep(random_base)


with DAG(
    dag_id="example_python_operator",
    schedule=None,
    start_date=pendulum.datetime(2021, 1, 1, tz="UTC"),
    catchup=False,
    tags=["core"],
) as dag:
    print_context_task = PythonOperator(
        task_id="print_context",
        python_callable=print_context,
    )

    end = EmptyOperator(task_id="end")

    for i in range(3):
        sleeping_task = PythonOperator(
            task_id=f"sleep_for_{i}",
            python_callable=my_sleeping_function,
            op_kwargs={"random_base": float(i) / 10},
        )
        sleeping_task >> end

    print_context_task >> end
