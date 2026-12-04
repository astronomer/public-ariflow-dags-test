"""Target DAG triggered by a controller DAG for AF3 (Airflow 3.x)."""

from __future__ import annotations

import pendulum

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator


def run_this_func(**context):
    message = (
        context["dag_run"].conf.get("message", "no message")
        if context.get("dag_run")
        else "no dag_run"
    )
    print(f"Remotely received value of {message} for key=message")


with DAG(
    dag_id="example_trigger_target_dag",
    default_args={"owner": "airflow"},
    schedule=None,
    start_date=pendulum.datetime(2021, 1, 1, tz="UTC"),
    catchup=False,
    is_paused_upon_creation=False,
    tags=["core"],
) as dag:
    run_this = PythonOperator(
        task_id="run_this",
        python_callable=run_this_func,
    )

    bash_task = BashOperator(
        task_id="bash_task",
        bash_command='echo "Here is the message: $message"',
        env={"message": '{{ dag_run.conf["message"] if dag_run else "" }}'},
    )
