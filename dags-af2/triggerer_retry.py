"""DAG demonstrating triggerer-based async tasks with retry."""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.sensors.time_sensor import TimeSensorAsync
from airflow.utils.timezone import utcnow

with DAG(
    dag_id="triggerer_retry",
    start_date=datetime(2021, 1, 1),
    schedule_interval=None,
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(seconds=5)},
    tags=["core"],
) as dag:
    wait = TimeSensorAsync(
        task_id="wait_for_time",
        target_time=(utcnow() + timedelta(seconds=5)).time(),
    )

    complete = BashOperator(
        task_id="complete",
        bash_command="echo 'Triggerer retry test complete'",
    )

    wait >> complete
