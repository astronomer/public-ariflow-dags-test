"""Example DAG demonstrating XComArgs for AF3 (Airflow 3.x)."""

from __future__ import annotations

import logging

import pendulum

from airflow.sdk import DAG, task
from airflow.providers.standard.operators.python import (
    PythonOperator,
    get_current_context,
)

log = logging.getLogger(__name__)


def generate_value():
    """Returns a sample string value."""
    return "Bring me a shrubbery!"


@task()
def print_value(value):
    """Logs the received value with context."""
    ctx = get_current_context()
    log.info("The knights of Ni say: %s (at %s)", value, ctx["ts"])


with DAG(
    dag_id="example_xcom_args",
    default_args={"owner": "airflow"},
    schedule=None,
    start_date=pendulum.datetime(2021, 1, 1, tz="UTC"),
    catchup=False,
    tags=["core"],
) as dag:
    task1 = PythonOperator(
        task_id="generate_value",
        python_callable=generate_value,
    )
    print_value(task1.output)
