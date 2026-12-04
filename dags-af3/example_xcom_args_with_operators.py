"""Example DAG demonstrating XComArgs with classic operators for AF3 (Airflow 3.x)."""

from __future__ import annotations

import logging

import pendulum

from airflow.sdk import DAG, task
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import get_current_context

log = logging.getLogger(__name__)


@task()
def print_value(value):
    """Logs the received value with context."""
    ctx = get_current_context()
    log.info("Received: %s (at %s)", value, ctx["ts"])


with DAG(
    dag_id="example_xcom_args_with_operators",
    default_args={"owner": "airflow"},
    schedule=None,
    start_date=pendulum.datetime(2021, 1, 1, tz="UTC"),
    catchup=False,
    tags=["core"],
) as dag:
    bash_op1 = BashOperator(task_id="produce_value_c", bash_command="echo c")
    bash_op2 = BashOperator(task_id="consume_value_d", bash_command="echo d")

    xcom_args_a = print_value("first!")
    xcom_args_b = print_value("second!")

    bash_op1 >> xcom_args_a >> xcom_args_b >> bash_op2
