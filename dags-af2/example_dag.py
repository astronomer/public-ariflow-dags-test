"""Simple example DAG for AF2 gitsync deployments."""

from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.dummy import DummyOperator

with DAG(
    dag_id="example_dag",
    start_date=datetime(2021, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=["core"],
) as dag:
    start = DummyOperator(task_id="start")
    hello = BashOperator(task_id="hello_world", bash_command="echo 'Hello, World!'")
    end = DummyOperator(task_id="end")

    start >> hello >> end
