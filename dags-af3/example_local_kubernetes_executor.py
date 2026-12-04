"""Example DAG demonstrating LocalKubernetesExecutor for AF3 (Airflow 3.x).

The LocalKubernetesExecutor runs tasks locally or on Kubernetes depending on
the queue assigned to the task.
"""

from __future__ import annotations

import pendulum

from airflow.sdk import DAG, task
from airflow.providers.standard.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator

LOCAL_QUEUE = "default"
KUBERNETES_QUEUE = "kubernetes"

with DAG(
    dag_id="example_local_kubernetes_executor",
    schedule=None,
    start_date=pendulum.datetime(2021, 1, 1, tz="UTC"),
    catchup=False,
    tags=["core"],
) as dag:
    start = EmptyOperator(task_id="start")

    # This task runs locally (default queue)
    local_task = BashOperator(
        task_id="run_on_local_executor",
        bash_command="echo 'Running on local executor'",
        queue=LOCAL_QUEUE,
    )

    # This task runs on Kubernetes executor
    kubernetes_task = BashOperator(
        task_id="run_on_kubernetes_executor",
        bash_command="echo 'Running on kubernetes executor'",
        queue=KUBERNETES_QUEUE,
    )

    end = EmptyOperator(task_id="end")

    start >> [local_task, kubernetes_task] >> end
