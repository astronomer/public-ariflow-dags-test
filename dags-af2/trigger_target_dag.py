"""Target DAG triggered by trigger_controller_dag."""

from airflow.models import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

dag = DAG(
    dag_id="trigger_target_dag",
    default_args={"start_date": days_ago(2), "owner": "airflow"},
    tags=["core"],
    schedule_interval=None,
    is_paused_upon_creation=False,
)


def run_this_func(**context):
    message = (
        context["dag_run"].conf.get("message", "no message")
        if context.get("dag_run")
        else "no dag_run"
    )
    print(f"Remotely received value of {message} for key=message")


run_this = PythonOperator(
    task_id="run_this",
    python_callable=run_this_func,
    dag=dag,
)

bash_task = BashOperator(
    task_id="bash_task",
    bash_command='echo "Here is the message: $message"',
    env={"message": '{{ dag_run.conf["message"] if dag_run else "" }}'},
    dag=dag,
)
